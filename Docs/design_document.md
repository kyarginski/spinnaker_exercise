# Technical Design Document: Scalable Brand-Preserving Short-Form Video Production Engine

This document outlines the production architecture for a scalable AI-driven short-form video generation pipeline processing several hundred clips daily across multiple brand identities. 

The pipeline orchestrates three image generation providers (WaveSpeed/Nano Banana Pro as primary, with Flux Kontext Max and Seedream v4.5 as fallbacks) and one motion-video provider (WaveSpeed/Kling v3 Standard), isolating the application layer from third-party API latency and failures through an asynchronous, queue-driven design.

---

## 1. Failure Modes Under Real Volume & Mitigations

Processing hundreds of vertical video clips daily exposes bottlenecks at the boundaries of network I/O, resource-heavy media processing, and third-party API limits. Below are the key failure modes and their mitigations, operating under the following top-level architectural flow:

```mermaid
graph LR
    A[Source Intake<br>Apify] --> B[Task Queue<br>Redis / BullMQ]
    B --> C[Frame Extraction<br>Isolated FFmpeg]
    C --> D[Image Gen<br>Nano Banana Pro / Fallbacks]
    D --> E[Motion Video<br>Kling v3 Standard]
    E --> F[Storage<br>R2 Storage]
    F --> G[Live Dashboard<br>Operator Review]

    style A fill:#f9f9f9,stroke:#333,stroke-width:1.5px
    style B fill:#f9f9f9,stroke:#333,stroke-width:1.5px
    style C fill:#f9f9f9,stroke:#333,stroke-width:1.5px
    style D fill:#f9f9f9,stroke:#333,stroke-width:1.5px
    style E fill:#f9f9f9,stroke:#333,stroke-width:1.5px
    style F fill:#f9f9f9,stroke:#333,stroke-width:1.5px
    style G fill:#e1f5fe,stroke:#03a9f4,stroke-width:2px
```

### 1.1. Video Generation Queue Latency and Thread Pool Exhaustion
* **The Failure Mode:** Video generation through Kling can take anywhere from a few minutes to over an hour during peak usage. Holding active database connections or worker threads open while waiting for third-party generations will deplete server thread pools, freezing the primary application.
* **Mitigation (Non-blocking Async Polling Workers):**
  * **Decoupled Job Submission:** The worker submits the task via an asynchronous HTTP POST, stores the returned transaction token (`provider_job_id`), updates the item status to `VIDEO_GENERATING`, and immediately releases its thread.
  * **Throttled Polling Queue:** A dedicated polling worker checks status via HTTP GET using an operator-configured polling interval with exponential backoff and random jitter to avoid rate-limiting.

### 1.2. CPU/Memory Starvation during FFmpeg Video Processing
* **The Failure Mode:** Extracting first frames from vertical (9:16) mobile-recorded videos (often encoded in high-bitrate HEVC or variable framerates) is intensely CPU and RAM bound. Running simultaneous FFmpeg processes inside the core web application will cause memory starvation and Out-of-Memory (OOM) crashes.
* **Mitigation (Isolated Keyframe Extraction Service):**
  * **Fast Demux Seek:** Extract only the very first keyframe (I-frame) without seeking or decoding deep into the stream:
    ```bash
    ffmpeg -ss 00:00:00 -i input_clip.mp4 -vframes 1 -f image2 -q:v 2 first_frame.jpg
    ```
  * **Resource Isolation:** Offload FFmpeg operations to an isolated service (e.g., containerized workers with configurable memory caps based on video file size and characteristics). A crash on a corrupted file will be contained without disrupting other generations.

### 1.3. Cascading Fallback Failures & Rate-Limit Exhaustion
* **The Failure Mode:** Under a heavy batch run, if the primary image provider (Nano Banana Pro) returns an HTTP 429 (Rate Limit) or HTTP 503 (Service Unavailable), an immediate unthrottled fallback to Flux will instantly rate-limit Flux as well, breaking the entire generation chain.
* **Mitigation (Redis Semaphores & Circuit Breakers):**
  * **Strict Concurrency Caps:** Implement Redis-backed semaphores. If the primary provider has a concurrency limit, our queue worker caps active requests to match. Excess tasks are held in Redis in a delayed state.
  * **Circuit Breaker:** If a provider's error rate exceeds a configurable threshold over a rolling window, the circuit breaker trips. Subsequent tasks bypass the failed provider and route directly to the active fallback for a cooldown period before initiating a slow canary recovery.

### 1.4. Storage URL Expiration during Queue Waits
* **The Failure Mode:** Input frames and source videos must be accessible via HTTP URLs. Standard 15-minute pre-signed URLs often expire before the motion-video provider attempts to fetch the files, resulting in silent 403 generation failures.
* **Mitigation (Configurable Long-Lived TTLs):**
  * Configure pre-signed URL expiration times (TTL) specifically for API-bound assets to be long-lived, aligned with average provider queue wait times.
  * Serve files through a secure gateway proxy that validates cryptographic tokens dynamically rather than exposing raw bucket URLs.

---

## 2. Batch Controls Architecture

To process selected pools of source clips across multiple registered brand identities with minimal operator input, the system utilizes a transaction-safe relational database schema and a deterministic queue-driven state machine.

### 2.1. PostgreSQL & Drizzle ORM Schema

```typescript
import { pgTable, uuid, text, integer, timestamp, jsonb } from 'drizzle-orm/pg-core';

export const batches = pgTable('batches', {
  id: uuid('id').defaultRandom().primaryKey(),
  status: text('status', { 
    enum: ['pending', 'processing', 'paused', 'completed', 'failed'] 
  }).default('pending').notNull(),
  operatorId: text('operator_id').notNull(),
  totalClips: integer('total_clips').notNull(),
  totalBrands: integer('total_brands').notNull(),
  createdAt: timestamp('created_at').defaultNow().notNull(),
  updatedAt: timestamp('updated_at').defaultNow().notNull(),
});

export const batchItems = pgTable('batch_items', {
  id: uuid('id').defaultRandom().primaryKey(),
  batchId: uuid('batch_id').references(() => batches.id, { onDelete: 'cascade' }).notNull(),
  sourceClipUrl: text('source_clip_url').notNull(),
  movementDescription: text('movement_description').notNull(),
  brandId: uuid('brand_id').notNull(),
  
  status: text('status', { 
    enum: ['pending', 'in_progress', 'completed', 'failed', 'skipped'] 
  }).default('pending').notNull(),
  
  currentStep: text('current_step', { 
    enum: ['frame_extraction', 'image_generation', 'video_generation', 'final_assembly', 'done'] 
  }).default('frame_extraction').notNull(),
  
  retryCount: integer('retry_count').default(0).notNull(),
  activeImageProvider: text('active_image_provider').notNull(),
  activeMotionProvider: text('active_motion_provider').notNull(),
  providerJobId: text('provider_job_id'),
  
  extractedFrameUrl: text('extracted_frame_url'),
  generatedFrameUrl: text('generated_frame_url'),
  finalVideoUrl: text('final_video_url'),
  
  errorLog: text('error_log'),
  auditTrail: jsonb('audit_trail').default([]).notNull(),
  createdAt: timestamp('created_at').defaultNow().notNull(),
  updatedAt: timestamp('updated_at').defaultNow().notNull(),
});
```

### 2.2. State Transition & Policy Matrix

| Error Context / Code | Pipeline Action | Transition / State Policy |
| :--- | :--- | :--- |
| **Transient Error** (Timeout, 5xx, 429) | **Auto-Retry** | Increments `retry_count`. Retries the same step using exponential backoff up to a configurable maximum limit. |
| **Provider Down** (Retries exhausted or breaker open) | **Trigger Fallback** | Changes `active_image_provider` to the next fallback, resets `retry_count` to 0, and logs the change to `audit_trail`. |
| **Content Safety** (HTTP 400 NSFW block) | **Skip & Log** | Sets item `status` to `skipped`, records the safety reason to `error_log`, and continues the batch. |
| **Unrecoverable** (Corrupted file or missing assets) | **Skip & Log** | Sets item `status` to `failed`, logs the error, and continues the batch. |
| **Threshold Breached** ($N$ consecutive item failures) | **Pause Batch** | Automatically updates the parent `batches.status` to `paused`. Workers halt pulling new items for this batch. |

### 2.3. System Crash Resumability (Self-Healing)
If a queue worker crashes or reboots midway through a batch, the system recovers without duplicate generation charges:
1. **At-Least-Once Delivery:** Jobs are only removed from Redis (BullMQ) once the worker explicitly marks them as `completed` or `failed`.
2. **Reconciliation Loop:** Upon startup, a query scans the database for any `batch_items` left in `in_progress` status.
3. **External State Sync:** For each item:
   * If `current_step = 'video_generation'` and a `provider_job_id` is present, the worker queries the provider's status API:
     * *Completed:* Downloads the output file to R2 storage and enqueues final assembly.
     * *Processing:* Resumes polling for that `provider_job_id`.
     * *Failed/Expired:* Triggers fallback provider or restarts the generation step.

### 2.4. Real-Time Operator Dashboard (SSE)
Instead of polling the database, the UI subscribes to **Server-Sent Events (SSE)** via a persistent connection to receive structured live JSON progress updates:
* **Progress Summary:** Global progress bar with color-coded counts: Completed, In Progress, Pending, Skipped, and Failed.
* **Interactive Controls:**
  * **Pause Batch:** Instantly pauses ingestion of new items.
  * **Resume Batch:** Transitions a paused batch back to processing, re-enqueuing remaining pending items.
  * **Force Retry:** Re-evaluates skipped or failed items.
  * **Manual Override:** Allows the operator to upload a custom PNG image to override a generated first frame, instantly forcing the pipeline to proceed directly to the motion step.

---

## 3. Prompt Versioning, Brand Preservation & Drift Detection

Maintaining brand consistency across multiple providers and over time is the most critical quality challenge.

### 3.1. Prompt Versioning Schema
Prompts are structured as configuration payloads, versioned with SHA-256 hashes, and stored in relation to their execution logs.

```typescript
export const prompts = pgTable('prompts', {
  id: uuid('id').defaultRandom().primaryKey(),
  name: text('name').notNull(),
  type: text('type', { enum: ['image_generation', 'motion_video'] }).notNull(),
  createdAt: timestamp('created_at').defaultNow().notNull(),
});

export const promptVersions = pgTable('prompt_versions', {
  id: uuid('id').defaultRandom().primaryKey(),
  promptId: uuid('prompt_id').references(() => prompts.id, { onDelete: 'cascade' }).notNull(),
  versionTag: text('version_tag').notNull(),
  sha256: text('sha256').notNull(),
  payload: jsonb('payload').$type<{
    systemInstruction: string;
    characterAnchor: string;
    negativePrompt: string;
    hyperparameters: {
      steps: number;
      cfgScale: number;
      seed: number;
      aspectRatio: string;
    }
  }>().notNull(),
  createdAt: timestamp('created_at').defaultNow().notNull(),
});
```

* **Comparison & Audit Trails:** Every `batch_item` references a specific `prompt_version_id`. The operator UI displays a visual diff comparing prompt text configurations side-by-side with their output images.
* **Instant Rollbacks:** Rollback is accomplished by updating the active prompt pointer for a specific brand identity in the database, requiring zero code redeployments.

### 3.2. Brand Preservation Evaluation (First-Frame Continuity)
If brand identity is currently text-driven (rather than using pre-registered reference images or custom LoRA assets), we cannot pre-load static reference photos. To prevent character and style drift across days and fallback providers, the pipeline implements an automated validation workflow on the generated first frame:

1. **Brand Onboarding Reference Generation:**
   * **Reference Registration:** During brand onboarding, a batch of candidate frames is generated, and the operator selects the best representation. This image is stored as the brand's reference anchor, and its face embedding vector (generated by InsightFace) is registered in the database.
   * **Similarity Verification:** For subsequent daily runs, the system compares the generated frame's face vector against the reference anchor vector.
   * **Policy Gates:** Based on operator-defined similarity thresholds:
     * *Pass:* Proceed to the motion-video step.
     * *Warn:* Proceed but flag the run in the database for post-generation manual review.
     * *Fail:* Mark the primary provider as failed and trigger fallback generation using the next image provider.

2. **CLIP Text-to-Image Description Alignment:**
   * Evaluate the textual alignment between the generated frame and the brand's registered text description using a CLIP model.
   * **Alignment Guard:** If the score falls below an operator-defined threshold, the frame is rejected (even if the face matches) to prevent stylistic or wardrobe violations.

### 3.3. Silent Quality Drift Detection (Automated Signals)
Silent quality drift occurs when a provider updates their base model, adjusts internal filters, or when prompt configurations degrade over time. We monitor this via an automated dashboard tracking four primary signals:
1. **Rolling Average Face Similarity:** Track the moving average of face similarity scores for each brand. A gradual downward trend alerts the engineering team that the generation style is drifting and the base prompt requires re-anchoring.
2. **Operator Rejection Rate (ORR):** Calculate the ratio of manual "Regenerate" clicks to total runs per brand. If the ORR exceeds an operator-defined percentage, it signals an aesthetic failure that automated similarity checks missed.
3. **Fallback Activation Rate (FAR):** Tracks the percentage of runs falling back from Nano Banana Pro to Flux. A spike in FAR warns us of potential aesthetic degradation due to the frequent use of fallback engines.
4. **Structural Contrast and Artifact Scanning:** Run basic image checks to detect completely black, blurred, or high-noise frames caused by silent provider-side safety blocks or server errors.

---

## 4. Three Questions You'd Want Answered Before Starting

To prevent architectural bottlenecks and ensure alignment, the following three questions must be clarified with stakeholders before taking ownership of the system:

1. **What are the provider-side guarantees around webhooks, job retention, and polling rate limits for WaveSpeed and Kling?**
   * *Why it matters:* If these providers support reliable, signed webhooks, we can avoid building and running polling worker resources. If webhooks are unsupported, we must know their API rate limits to design a polling interval that prevents API key blocking.

2. **How is brand identity currently registered, and what is the technical roadmap for asset conditioning?**
   * *Why it matters:* If brand identity is strictly text-based, character consistency is highly dependent on prompt styling and seed anchoring. We need to know if the engineering roadmap includes migrating to image-to-image conditioning (such as IP-Adapter or InstantID) or custom-trained LoRA weights on our fallback providers, which would require schema and storage adaptations in our Brand Registry.

3. **Which operational metric matters most to the business: character consistency, total generation throughput, API cost, or operator review time?**
   * *Why it matters:* A business prioritizing absolute consistency requires strict automated similarity thresholds, leading to frequent fallbacks, longer generation times, and higher API costs. If the business prioritizes throughput and cost, we must loosen similarity thresholds and rely more on automated, unreviewed completions.
