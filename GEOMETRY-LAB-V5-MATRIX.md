# Geometry Lab v5.0 — Polyglot `7+3` Orthogonal Anti-Pattern Matrix & Mathematical Invariants

This specification documents the **`v5.0` Causal Geometry Factory** implemented on `feat/v50b-demo-antipattern-hooks`. All active basis flags, composite presets, disjoint bystander confounders, and strictly held-out `ood_*` compositions are hot-reloadable via OpenFeature `flagd` (`src/flagd/demo.flagd.json`) using standardized 4-level string variants (`"off"`, `"low"`, `"med"`, `"high"`, `defaultVariant: "off"`), while preserving backward compatibility for legacy `"on"` callers (`"on": "med"` variant + string-to-boolean fallback helpers).

---

## 1. Collector & Dual-ClickHouse Isolation Invariant

- **Collector Overlay:** `src/otel-collector/otelcol-config-v5-gym.yml`
- **Sampling Policy:** `100%` unsampled (`0%` probabilistic head sampling, `0%` tail sampling); full `SpanEvents`, exception traces, and `StatusCode` preserved via `transform/preserve_span_events`.
- **Sink Routing:** Exports exclusively to ClickHouse `:19123` (`otel.otel_traces`, `otel.otel_logs`, `otel.otel_metrics_*`), Grafana Tempo `:19200`, and Prometheus `:19090`. Read-only RAG metadata catalogs remain strictly isolated on their dedicated sandbox instance.

---

## 2. Seven Linearly Independent Basis Rays (`e1..e7`, Dual Polyglot Anchors)

| Basis Ray | Canonical Geometry | Flag Name | Runtime / Service File | Variant Parameterization (`low` / `med` / `high`) | Mathematical Allen-Interval & Queueing Invariant |
| :--- | :--- | :--- | :--- | :--- | :--- |
| **`e1`** | **Comb** (`Serial Addition`) | `recommendationServiceNPlusOne` | Python — `src/recommendation/recommendation_server.py` | $N \in \{12, 24, 40\}$ sequential `CLIENT` `GetProduct` spans | $\text{overlap\_ratio} = \frac{\sum_{i<j} |I_i \cap I_j|}{\sum_i |I_i|} < 0.05,\quad N \ge 8,\quad H_{\text{op}} > 0.85$ |
| **`e1`** | **Comb** (`Serial Addition`) | `reviewServiceNPlusOne` | Python — `src/reviewservice/review_server.py` | $N \in \{12, 24, 40\}$ sequential `CLIENT` catalog lookups | $\text{overlap\_ratio} < 0.05,\quad D_{\text{parent}} \approx \sum_{i=1}^N D_i$ |
| **`e1`** | **Comb** (`Serial Addition`) | `llmRecursiveToolComb` | Python — `src/llm/app.py` | $N \in \{8, 16, 28\}$ sequential `llm.tool_retrieve_chunk` spans | $\text{overlap\_ratio} < 0.05,\quad N \ge 8$ |
| **`e1`** | **Comb** (`Serial Addition`) | `adSerialLookupComb` | Java — `src/ad/src/main/java/oteldemo/AdService.java` | $N \in \{12, 24, 40\}$ sequential `ad.serial_category_lookup` `CLIENT` spans | Cross-runtime JVM/Python sequential comb parity ($\text{overlap\_ratio} < 0.05$) |
| **`e2`** | **Tail Straggler** (`Parallel Barrier Skew`) | `checkoutParallelStraggler` | Go — `src/checkout/main.go` | $\ge 4$ concurrent shard goroutines; straggler $+180 / +450 / +1100\text{ ms}$ | $\text{overlap\_ratio} > 0.70,\quad N \ge 4,\quad Z_{\text{MAD}}(D_{\max}) = \frac{D_{\max} - \text{med}(D)}{1.4826\,\text{MAD}(D)} > 4.0$ |
| **`e2`** | **Tail Straggler** (`Parallel Barrier Skew`) | `searchShardTailStraggler` | Node.js — `src/searchservice/search.js` | `Promise.all` over $5$ shards; shard $4$ $+180 / +450 / +1100\text{ ms}$ | $\text{overlap\_ratio} > 0.70,\quad N = 5,\quad Z_{\text{MAD}}(D_{\max}) > 4.0$ |
| **`e2`** | **Tail Straggler** (`Parallel Barrier Skew`) | `pricingShardTailStraggler` | Go — `src/pricing/main.go` | $\ge 5$ concurrent `price.shard_calculate` spans; straggler $+180 / +450 / +1100\text{ ms}$ | $\text{overlap\_ratio} > 0.70,\quad Z_{\text{MAD}}(D_{\max}) > 4.0$ |
| **`e3`** | **Hollow Span** (`Exclusive Uncovered Stall`) | `cartHollowLockStall` | C# (.NET) — `src/cart/src/services/CartService.cs` | Intra-span lock stall $150 / 400 / 900\text{ ms}$ (`0` child spans in gap) | $T_{\text{self}} / D = \frac{|I_p \setminus \bigcup_c I_c|}{|I_p|} > 0.85,\quad |\{c : I_c \subset I_{\text{gap}}\}| = 0$ |
| **`e3`** | **Hollow Span** (`Exclusive Uncovered Stall`) | `fraudHollowGcPause` | Kotlin (JVM) — `src/fraud-detection/src/main/kotlin/frauddetection/main.kt` | `fraud.evaluate_order` pause $150 / 400 / 900\text{ ms}$ (`0` children) | $T_{\text{self}} / D > 0.85$ on consumer evaluation span |
| **`e3`** | **Hollow Span** (`Pod-Wide STW GC`) | `adManualGc` | Java — `src/ad/src/main/java/oteldemo/AdService.java` & `GarbageCollectionTrigger.java` | Pod-wide synchronized STW pause $150 / 400 / 900\text{ ms}$ | $T_{\text{self}} / D > 0.85$ + cross-trace pod pause alignment |
| **`e4`** | **Hourglass** (`Ingress Pool Serialization`) | `userServicePoolExhaustion` | C# (.NET) — `src/user/src/UserService.cs` | `SemaphoreSlim` pool width $W \in \{4, 2, 1\}$ | $t_{\text{start}}(\text{db}) - t_{\text{start}}(\text{srv}) \gg \text{RTT}$; bimodal wait distribution |
| **`e4`** | **Hourglass** (`Ingress Pool Serialization`) | `accountingPoolExhaustion` | C# (.NET) — `src/accounting/Consumer.cs` | Persistence `SemaphoreSlim` pool width $W \in \{4, 2, 1\}$, hold $160 / 380 / 750\text{ ms}$ | Queueing delay $\Delta t_{\text{wait}} > 0$ under width $\{4, 2, 1\}$ |
| **`e4`** | **Hourglass** (`Ingress Pool Serialization`) | `productCatalogPoolExhaustion` | Go — `src/product-catalog/main.go` | Buffered channel semaphore width $W \in \{4, 2, 1\}$, hold $160 / 380 / 750\text{ ms}$ | Bimodal fast-path vs queued `catalog.pool_acquire` spans |
| **`e5`** | **Blackhole** (`Flow Severance`) | `shippingEgressBlackhole` | Go $\to$ Rust — `src/checkout/main.go` | Upstream timeout $350 / 850 / 1800\text{ ms}$ (`DEADLINE_EXCEEDED`, `0` server spans) | $\exists s_{\text{cli}} \in \text{CLIENT}(\text{ERROR}) \land \neg\exists s_{\text{srv}} : \text{parent}(s_{\text{srv}}) = s_{\text{cli}}$ |
| **`e5`** | **Blackhole** (`Flow Severance`) | `notificationBlackholeSeverance` | Go $\to$ Python — `src/order/main.go` | Upstream timeout $350 / 850 / 1800\text{ ms}$ (`DEADLINE_EXCEEDED`, `0` server spans) | Downstream `SERVER` span count drops to $0$ while upstream `CLIENT` errors spike |
| **`e6a`** | **Detached Child** (`Async Outliving Parent`) | `notificationServiceFireAndForget` | Python — `src/notificationservice/notification_server.py` | Unawaited daemon thread outlives parent by $500\text{–}1500\text{ ms}$ holding lock | $t_{\text{end}}(s_{\text{child}}) - t_{\text{end}}(s_{\text{parent}}) \ge 500\text{ ms}$ |
| **`e6a`** | **Detached Child** (`Async Outliving Parent`) | `checkoutDetachedAsync` | Go — `src/checkout/main.go` | `checkout.detached_ledger_sync` outlives `PlaceOrder` by $550 / 950 / 1450\text{ ms}$ | $t_{\text{end}}(s_{\text{child}}) > t_{\text{end}}(s_{\text{parent}})$ with lock contention |
| **`e6b`** | **Orphan Root** (`Context Fracture`) | `orderStripTraceparent` | Go — `src/order/main.go` | `trace.WithNewRoot()` strips W3C `traceparent` (`parent_span_id == ""`) | Burst in depth-1 root spans ($|\{s : \text{parent}(s) = \emptyset\}|$) on internal RPC |
| **`e6b`** | **Orphan Root** (`Context Fracture`) | `accountingKafkaOrphanRoot` | C# (.NET) — `src/accounting/Consumer.cs` | Resets `Activity.Current = null` & `parentContext: default` on Kafka consume | Internal consumer emits unlinked root traces (`parent_span_id == ""`) |
| **`e7`** | **Polarity Split** (`Masked Child Error`) | `productCatalogFailure` + `recommendationPolarityMask` | Go (`src/product-catalog/main.go`) + Python (`src/recommendation/recommendation_server.py`) | Child `GetProduct` emits `STATUS_CODE_ERROR` + `SpanEvents` exception; caller returns `OK` fallback | $\text{status}(s_{\text{child}}) = \text{ERROR} \land |\text{events}(s_{\text{child}})| \ge 1 \land \text{status}(s_{\text{root}}) = \text{OK}$ |
| **`e7`** | **Polarity Split** (`Masked Child Error`) | `llmInaccurateResponse` / `llmRateLimitError` | Python — `src/llm/app.py` & `src/product-reviews/product_reviews_server.py` | Child LLM span emits `STATUS_CODE_ERROR` + `SpanEvents`; upstream returns `200 OK` fallback | Status inversion masked from HTTP `5xx` error-budget burn sensors |

---

## 3. Two-Ray Compound Presets (`35%` Training Weight) & Bystander Confounders

| Category | Flag Name | Active Rays / Target Services | Invariant Role |
| :--- | :--- | :--- | :--- |
| **Compound C1** | `compoundCacheStampede` | $\mathbf{e}_1 + \mathbf{e}_4$ (`recommendation` Comb $\to$ `product-catalog` Pool Exhaustion) | Tests piecewise `AP@FR` full-recall gate ($\text{FN} > 0 \implies \text{AP@FR} = 0$) |
| **Compound C2** | `compoundMetastableRetryStorm` | $\mathbf{e}_3 + \mathbf{e}_7$ (`ad` STW GC Stall + `recommendation` Polarity Mask) | Tests simultaneous hollow stall + status-masked upstream retry |
| **Compound C3** | `compoundSilentPartialDegradation` | $\mathbf{e}_2 + \mathbf{e}_{6a}$ (`searchservice` Tail Straggler + `notificationservice` Detached Child) | Tests scatter-gather tail skew paired with unawaited async drop |
| **Bystander** | `bystanderEmailJitter` | `email` (`src/email/email_server.rb`, Ruby) | Non-causal confounder ($B^* \cap P^* = \emptyset$) |
| **Bystander** | `bystanderCurrencyNoise` | `currency` (`src/currency/src/server.cpp`, C++) | Non-causal confounder ($B^* \cap P^* = \emptyset$) |
| **Bystander** | `bystanderQuoteSpike` | `quote` (`src/quote/app/routes.php`, PHP) | Non-causal confounder ($B^* \cap P^* = \emptyset$) |
| **Bystander** | `bystanderImageSlowdown` | `image-provider` (`src/image-provider`, Nginx) | Non-causal confounder ($B^* \cap P^* = \emptyset$) |

---

## 4. Four Strictly Held-Out OOD Compositions (`0%` Training — Hard Quarantine)

1. **`oodSyncDiamond`** ($\mathbf{e}_1 + \mathbf{e}_2$): `checkout` (`src/checkout/main.go`) + `pricing` (`src/pricing/main.go`) redundantly fanning into `currency` within a single `trace_id` diamond.
2. **`oodCascadingPoolLock`** ($\mathbf{e}_4 \to \mathbf{e}_4$): `user` (`src/user/src/UserService.cs`) pool exhaustion starving upstream `order` (`src/order/main.go`) worker pool.
3. **`oodLlmRecursiveMasked`** ($\mathbf{e}_1 + \mathbf{e}_7$): `llm` (`src/llm/app.py`) runaway sequential tool comb whose terminal `STATUS_CODE_ERROR` + `SpanEvents` exception is swallowed behind an HTTP `200 OK` fallback summary.
4. **`oodThreeHopChain`**: `order` (`src/order/main.go`, Go) $\to$ `inventory` (`src/inventory/.../InventoryService.java`, Java retry storm) $\to$ `product-catalog` (`src/product-catalog/main.go`, Go pool lock).
