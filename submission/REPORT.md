# Báo cáo Day 25: SRE cho dịch vụ LLM

Họ tên: Cao Thanh Tùng · MSSV: 2A202603982 · Máy đo (CPU, số lõi, OS, Python): AMD Ryzen 5 5600H with Radeon Graphics (6 lõi / 12 luồng), Windows 11 Home Single Language 10.0.26200, Python 3.14.2

Mọi số liệu dẫn kèm đường dẫn tệp trong `results/`.

## Phần A: SLI, SLO và baseline

**A1.** SLI đã chọn và lý do tách TTFT/TPOT:

- **SLI Availability:** tỉ lệ request trả về `HTTP 200` trên tổng số request hợp lệ (`status == 200 / requests`), với mục tiêu SLO **≥ 99% trong cửa sổ 30 ngày** (`submission/slo.json`). Trong `results/baseline.json` (137 request của tenant `shop` ở 8 req/s), `success_rate = 1.0`, `good_rate = 1.0`, `meets_slo = true`.
- **SLI Latency:** tách riêng hai chỉ số cho phản hồi streaming:
  - **TTFT (Time To First Token):** thời gian từ khi gateway nhận request đến khi nhận token đầu tiên (`ttft_ms`), với mục tiêu SLO **p95 ≤ 800 ms**. Tại baseline (`results/baseline.json`): `p50 = 129.5 ms`, `p95 = 193.9 ms`, `p99 = 261.3 ms`.
  - **TPOT (Time Per Output Token):** khoảng thời gian trung bình giữa các token sinh ra (`tpot_ms`). Tại baseline (`results/baseline.json`): `p50 = 8.41 ms`, `p95 = 8.59 ms`.
- **Lý do không gộp TTFT và TPOT:** hai chỉ số đo hai giai đoạn và nút thắt hoàn toàn khác nhau. TTFT phản ánh cảm nhận "độ phản hồi tức thì" của người dùng và chịu chi phối bởi hàng đợi slot, pha prefill prompt, retry và backoff sleep. TPOT phản ánh tốc độ stream đều đặn trong pha decode (phụ thuộc kích thước model, memory bandwidth, độc lập với độ dài câu trả lời). Nếu gộp thành một "total latency", một câu trả lời dài 500 token tự nhiên sẽ có tổng thời gian lớn dù TTFT rất nhanh, che lấp lỗi tắc nghẽn hàng đợi hoặc retry chậm ở token đầu.

**A2.** p95 TTFT tự tính và so với `results/baseline.json`:

Đoạn Python tự tính lại từ `results/baseline.requests.jsonl` (137 dòng, toàn bộ `status == 200`):

```python
import json
from pathlib import Path

recs = [json.loads(l) for l in Path("results/baseline.requests.jsonl").read_text(encoding="utf-8").splitlines() if l.strip()]
ttft = sorted(r["ttft_ms"] for r in recs if r.get("status") == 200 and r.get("ttft_ms") is not None)
n = len(ttft)
nearest_rank_p95 = ttft[min(n - 1, int(0.95 * n))]          # index 130 -> 193.9 ms
pos = 0.95 * (n - 1); lo = int(pos)
linear_interp_p95 = ttft[lo] + (pos - lo) * (ttft[min(n - 1, lo + 1)] - ttft[lo])  # 180.46 ms
```

- Kết quả theo phương pháp nearest-rank (`int(0.95 * n)`) là **`193.9 ms`**, **khớp hoàn toàn** với `ttft_ms.p95 = 193.9` trong `results/baseline.json` (do `vlab/gateway.py` dùng đúng công thức `s[min(len(s) - 1, int(q * len(s)))]`).
- Nếu tính bằng nội suy tuyến tính trên `0.95 * (n - 1)` thì ra **`180.46 ms`** (lệch `13.44 ms`) do sự khác biệt về cách chọn chỉ số percentile khi kích thước mẫu nhỏ (`n = 137`).

**A3.** Error budget 30 ngày (phút, số request lỗi ở 300 req/phút):

- Với SLO khả dụng `99%` trong cửa sổ 30 ngày (`30 × 24 × 60 = 43.200 phút`), error budget là `1%`:
  - **Theo thời gian:** `43.200 × 0.01 = 432 phút` (= 7 giờ 12 phút downtime tương đương).
  - **Theo số request ở 300 req/phút:** tổng lưu lượng 30 ngày = `300 × 43.200 = 12.960.000 request` ⇒ budget lỗi = `12.960.000 × 0.01 = 129.600 request lỗi`.

## Phần B: Resilience dưới chaos

**B1.** Bảng trước/sau theo từng hook:

| Thay đổi | errors: success / p95 / amp | outage: success / p95 / amp | ratelimit: success / p95 / amp |
|---|---|---|---|
| starter (`results/before/chaos.json`) | `0.7681` / `156.4 ms` / `1.0` | `0.0` / `None` / `1.0` | `0.8395` / `175.6 ms` / `1.0` |
| + `is_retryable` + `max_attempts=3` (`results/before/b1_retry/chaos.json`) | `0.9855` / `158.6 ms` / `1.275` | `0.0` / `None` / `3.0` | `0.8519` / `178.0 ms` / `1.309` |
| + `backoff_delay` tôn trọng `retry-after` ≤ 2s (`results/before/b2_backoff_full_ra/chaos.json`) | `1.0` / `200.5 ms` / `1.29` | `0.0` / `None` / `3.0` | `0.9259` / `2129.3 ms` / `1.309` |
| + `backoff_delay` đặt trần `cap=0.40s` (`results/before/b2_backoff_capped/chaos.json`) | `1.0` / `204.0 ms` / `1.29` | `0.0` / `None` / `3.0` | `0.8765` / `893.9 ms` / `1.444` |
| + `CircuitBreaker` (5 lỗi / 4s) + `fallback-small` (`results/before/b3_breaker_fallback/chaos.json`) | `1.0` / `205.6 ms` / `1.29` | `1.0` / `117.6 ms` / `1.174` | `0.9012` / `1668.3 ms` / `1.778` |
| **Bản cuối (đủ B+C+D)** (`results/chaos.json`) | **`1.0` / `204.4 ms` / `1.29`** | **`1.0` / `155.0 ms` / `1.217`** | **`0.8642` / `935.9 ms` / `1.481`** |

Nhận xét cơ chế:
- Thêm `is_retryable` + `max_attempts=3` nâng `errors.success_rate` từ `0.7681` lên `0.9855`, nhưng ở `outage` khiến `amplification` vọt lên `3.0` vì retry mù quáng vào model đã chết.
- Thêm `backoff_delay` (exponential `base=0.04s` + full jitter) giải tỏa va chạm retry, đưa `errors.success_rate` lên `1.0` (`p95 = 200.5 ms`, `amp = 1.29`).
- Thêm `CircuitBreaker` (`failure_threshold=5`, `reset_s=4.0`, chỉ cho đúng 1 probe khi `half_open`) + `fallback_model="fallback-small"` giúp `outage` chuyển mạch nhanh sang `fallback-small` (`fallback_share = 1.0` ở `results/chaos.json`), đạt `success_rate = 1.0`, `p95 = 155.0 ms` và kéo `amplification` từ `3.0` xuống **`1.217`** (đạt cả hai ngưỡng R2: `errors ≥ 0.97`, `outage ≥ 0.95`, `amp ≤ 1.6`).

**B2.** Status được retry và lý do:

- **Retry `{429, 500, 502, 503, 504}`:** đây là các lỗi tạm thời (rate limit nhất thời, lỗi backend/upstream chập chờn hoặc timeout) có xác suất thành công cao khi thử lại sau một khoảng backoff ngắn.
- **Không retry `400, 401, 403, 404, 422`:** đây là lỗi cố định phía client (payload sai schema, thiếu/sai `x-api-key`, không đủ quyền, sai endpoint). Retry `400` hay `401` không bao giờ tự khỏi; ngược lại nó gây 3 tác hại: (1) nhân tải vô ích lên provider (`amplification` tăng gấp bội), (2) kéo dài TTFT của chính request đó trước khi trả lỗi, và (3) với `401`/`403` có thể kích hoạt cơ chế khóa tài khoản hoặc làm gateway đánh dấu nhầm circuit breaker thành `open` khi một tenant gửi sai key liên tục.

**B3.** Đánh đổi `retry-after` với TTFT ở `ratelimit`:

- Trong `ratelimit`, provider cắt ITPM còn `15.000 tokens/phút` (~250 tok/s ≈ 3.4 req/s với prompt ~72 token) trong khi tải là 8 req/s, nên phát sinh `429` kèm header `retry-after` tối thiểu `1 s` (làm tròn `max(1, round(wait))`).
- **Nếu chờ đủ `retry-after` (tối đa 2s, `results/before/b2_backoff_full_ra/chaos.json`):** `success_rate` đạt `0.9259`, nhưng `p95 TTFT` vọt lên **`2129.3 ms`** (gấp ~2.66 lần SLO `800 ms`), khiến `good_rate` tụt xuống còn `0.8148` vì hầu hết request retry đều trễ SLO.
- **Lựa chọn của bài:** đặt trần `cap = 0.40 s` cho `backoff_delay` (`min(0.40, max(retry_after_s, exp_delay))`). Trong bản cuối (`results/chaos.json`), `p95 TTFT` giảm hơn một nửa còn **`935.9 ms`**, `good_rate = 0.8025` (gần như tương đương), `success_rate = 0.8642` và `amplification = 1.481` (giảm từ `1.778` ở mốc `b3_breaker_fallback`). Do provider dùng chung một ITPM bucket theo `api_key` cho cả `main-large` và `fallback-small`, khi bucket đã cạn thì mọi fallback vẫn dính `429` — nên ở `ratelimit` cần ưu tiên bảo vệ độ trễ và tránh giữ kết nối chờ đợi lâu; nếu muốn cải thiện `good_rate` hơn nữa trong thực tế cần thêm token-bucket ITPM chủ động tại gateway hoặc phân tách key/provider.

## Phần C: Công bằng giữa tenant và load shedding

**C1.** Cách chọn `tenant_rate_per_s`, `tenant_burst`:

- Provider `main-large` có `6` decode slot, thời gian phục vụ trung bình đo ở baseline là ~`0.395 s` (`results/baseline.requests.jsonl`) ⇒ công suất tối đa ~`15.2–16.3 req/s`.
- Tôi chọn **`tenant_rate_per_s = 10.0`** và **`tenant_burst = 12`** trong `submission/policy.py`:
  1. Đủ rộng cho tải Poisson `8 req/s` của một tenant bình thường (`baseline` 137 req/15s đạt `success_rate = 1.0`, không bị `429` oan).
  2. Trong `fairness` (`shop` 5 req/s + `noisy` 30 req/s), token bucket ghìm `noisy` xuống tối đa ~10 req/s sau burst đầu, giữ tổng tải vào provider (`5 + 10 = 15 req/s`) nằm trong vùng capacity của `main-large`.
  3. Kết hợp **`max_inflight = 10`** (6 slot chạy + tối đa 4 request chờ, cộng thêm xả sớm khi `recent_p95_ttft_ms > 650 ms` và `inflight >= 8`) để phần lưu lượng vượt ngưỡng không làm phình hàng đợi.

**C2.** 503 sớm so với xếp hàng, số `shop`/`noisy` trước và sau:

- **Cơ chế:** Khi không xả tải, hàng đợi chung tại provider phình to theo cấp số nhân: `noisy` bơm 30 req/s chiếm hết 6 slot và tạo hàng đợi hàng chục request, khiến request của `shop` dù gửi đúng tốc độ 5 req/s cũng phải chờ hàng giây trước khi đến lượt token đầu, vi phạm SLO 800 ms. Ngược lại, trả `503` ngay (`should_shed`) hoặc `429` ngay tại gateway giữ chiều dài hàng đợi `L ≤ max_inflight`, bảo đảm các request được nhận vào đều có TTFT nằm gọn dưới 800 ms.
- **Số liệu trước/sau:**
  - **Trước (`results/before/fairness.json`):** `shop` có `36 req`, `success_rate = 1.0` nhưng **`good_rate = 0.1111`**, `p95 TTFT = 9860.1 ms` (`p50 = 6756.0 ms`); `noisy` có `305 req`, `good_rate = 0.0525`, `p95 TTFT = 9826.0 ms` (`200: 276`, `429: 28`, `504: 1`).
  - **Sau (`results/fairness.json`):** `shop` đạt **`good_rate = 0.9444`** (`200: 34`, `503: 2`), `p95 TTFT` giảm 43 lần còn **`228.5 ms`** (`p50 = 149.6 ms`); `noisy` bị chặn bớt ở cổng (`429: 194`, `503: 7`, `200: 104`), các request lọt qua đều đạt chuẩn với `good_rate = 0.341` và `p95 TTFT = 298.4 ms`.

**C3.** Token bucket khi có nhiều replica và bản production:

- **Vấn đề khi chạy 3 replica gateway:** `TokenBucket` trong `submission/policy.py` lưu trạng thái (`tokens`, `_last`) trong RAM của từng tiến trình. Khi đặt sau load balancer cho 3 replica mà không đồng bộ, mỗi replica cấp độc lập `10 req/s` (`burst 12`), dẫn đến giới hạn thực tế cho `noisy` bị nhân 3 lên **`30 req/s` (`burst 36`)** — làm vô hiệu hóa lớp bảo vệ và khiến provider quá tải trở lại.
- **Thiết kế production:**
  1. **Trạng thái phân tán nguyên tử:** lưu bucket trên **Redis** và cập nhật bằng **Lua script** (hoặc `EVALSHA`) để phép đọc-nạp-trừ diễn ra nguyên tử (atomic), tránh race condition giữa nhiều replica.
  2. **Giới hạn theo Token (TPM — input + output tokens) thay vì chỉ req/s:** chi phí GPU/KV-cache của LLM phụ thuộc lớn vào độ dài prompt và `max_tokens`. Cần trừ token ước lượng theo `input_tokens` lúc vào (admission) và điều chỉnh phần dư theo `output_tokens` thực tế sau khi stream xong.

## Phần D: Capacity, đầu gối, Little's law

**D1.** Đầu gối trước và sau, goodput theo offered:

| Offered (req/s) | Starter `goodput_rps` (`results/before/ramp.csv`) | Starter `p95 TTFT` / `good_rate` | Policy mới `goodput_rps` (`results/ramp.csv`) | Policy mới `p95 TTFT` / `good_rate` |
|---:|---:|---|---:|---|
| `4` | `3.50` | `152.6 ms` / `1.0` | `3.50` | `157.1 ms` / `1.0` |
| `8` | `6.33` | `188.9 ms` / `1.0` | `6.33` | `190.4 ms` / `1.0` |
| `12` | `11.83` | `393.1 ms` / `1.0` | `11.50` | `324.2 ms` / `0.9718` |
| `16` | **`17.50`** | `718.1 ms` / `1.0` | `16.17` | `359.1 ms` / `0.9238` |
| `20` | `7.17` | `1475.2 ms` / `0.3707` | `15.67` | `377.0 ms` / `0.8103` |
| `24` | `8.67` | `3110.3 ms` / `0.3586` | `16.00` | `424.3 ms` / `0.6621` |
| `28` | **`3.00`** | `4977.6 ms` / `0.1017` | **`16.67`** | `425.5 ms` / `0.565` |

- **Starter (`results/before/ramp_meta.json`):** `max_goodput_rps = 17.5`, `first_step_below_slo_rps = 20`. Đầu gối nằm ngay sau **16 req/s**: từ 20 req/s trở lên hàng đợi phình, `p95 TTFT` vọt lên `1475.2 → 4977.6 ms`, goodput sụp đổ từ `17.5` xuống chỉ còn **`3.0 req/s`** ở bậc 28 req/s (hiện tượng thrashing).
- **Policy mới (`results/ramp_meta.json`):** `max_goodput_rps = 16.67`, `first_step_below_slo_rps = 12` (do giới hạn `max_inflight=10` bắt đầu xả bớt đỉnh burst Poisson), nhưng từ 16 đến 28 req/s hệ thống **giữ phẳng goodput (plateau)** quanh `15.67–16.67 req/s` và giữ `p95 TTFT ≤ 425.5 ms`. Tại bậc `28 req/s`, goodput đạt **`16.67 req/s` (= 100% `max_goodput_rps`**, vượt xa ngưỡng 80%).

**D2.** Kiểm Little's law:

- Theo định luật Little `L = λ · W`, khi bão hòa `S = 6` decode slot của `main-large` (`L = 6`), thông lượng tối đa lý thuyết là `λ_max = S / W`.
- Từ thông số cấu hình provider (`vlab/provider.py` với `max_tokens = 32`): `W_0 = 0.12 + 31 × 0.008 = 0.368 s` ⇒ `λ_max ≈ 6 / 0.368 = 16.30 req/s`.
- Từ thời gian phục vụ thực tế đo trong `results/baseline.requests.jsonl` (`mean_total_ms = 394.5 ms`, gồm `mean_ttft_ms = 133.1 ms` + `31 × 8.42 ms` decode + overhead Python/HTTP) ⇒ `W = 0.3945 s` ⇒ `λ_max = 6 / 0.3945 = 15.21 req/s`.
- Giá trị đo `max_goodput_rps = 16.67 req/s` trong `results/ramp_meta.json` khớp rất sát khoảng lý thuyết `15.21–16.30 req/s` (sai lệch nhỏ ~2–9% do cửa sổ đo mỗi bậc chỉ 6 giây với lưu lượng Poisson ngẫu nhiên và TTFT dao động trong khoảng `0.7–1.3 × 120 ms`).

**D3.** Số replica cho 60 req/s và giả định:

- **Giả định:** tải mục tiêu `60 req/s` (Poisson, profile token tương đương baseline ~72 input / 32 output tokens), giữ **mức sử dụng an toàn ≤ 75%** công suất `15.21 req/s` (để p95 TTFT luôn dưới 800 ms khi có burst) và dự phòng **N+1** chịu lỗi mất 1 node.
- **Provider (`main-large`):** công suất an toàn mỗi replica = `15.21 × 0.75 ≈ 11.4 req/s`. Số replica hoạt động = `ceil(60 / 11.4) = 6`, cộng dự phòng N+1 ⇒ cần **7 replica provider**.
- **Gateway:** mỗi request chủ yếu chờ I/O stream SSE nên CPU nhẹ hơn provider nhiều, nhưng để chịu tải 60 req/s với `max_inflight` cục bộ, không có single point of failure và hỗ trợ rolling deploy qua `/readyz` ⇒ cần tối thiểu **3 replica gateway** (kèm **1 cụm Redis** dùng chung cho token bucket phân tán).

## Phần E: Cảnh báo, runbook, postmortem

**E1.** Ngưỡng và % budget mỗi rule:

Trong `submission/alerts.json` sử dụng 3 luật đa cửa sổ (multi-window, cửa sổ ngắn = `1/12` cửa sổ dài) với cửa sổ SLO 30 ngày (`720 giờ`):

| Rule (`submission/alerts.json`) | Severity | Long / Short | Burn rate | % Budget cửa sổ dài | Kết quả trên `results/alerts.json` |
|---|---|---|---:|---:|---|
| `page-fast` | `page` | `60m` / `5m` | `14.4` | `14.4 × (1 / 720) = 2.0%` trong 1 giờ | Bắt `fast_burn` sau **`34 phút`** (`budget_consumed = 0.0466`); **không** page `blip` (`budget_consumed = 0.0029`) |
| `page-slow` | `page` | `360m` / `30m` | `6.0` | `6.0 × (6 / 720) = 5.0%` trong 6 giờ | Bắt `slow_burn` sau **`273 phút`** (`budget_consumed = 0.024`); **không** page `chronic` |
| `ticket-chronic` | `ticket` | `4320m` / `360m` | `1.0` | `1.0 × (72 / 720) = 10.0%` trong 3 ngày | Tạo ticket `chronic` sau **`2200 phút`** (`budget_consumed = 0.1913`), `chronic_paged = false` |

- Cửa sổ dài lọc bỏ spike ngắn (`blip` 3 phút hay 6 spike 1 phút 5%, giúp `noise_pages = 0` trên toàn bộ 30 ngày). Cửa sổ ngắn giúp cảnh báo tắt nhanh ngay sau khi sự cố kết thúc thay vì kẹt cảnh báo suốt 1–6 giờ.

**E2.** Runbook cảnh báo page nhanh:

- **Tên cảnh báo:** `page-fast` (`severity: page`) — Tốc độ đốt error budget vượt `14.4×` SLO (`> 14.4%` lỗi tức thời khi SLO 99%) ở cả cửa sổ 60 phút và 5 phút.
- **Triệu chứng:** Tỉ lệ request trả `502`/`503`/`504`/`429` tăng đột biến hoặc `ttft_ms > 800 ms` kéo dài; người dùng agent CSKH gặp lỗi hoặc chậm phản hồi đầu.
- **Dashboard & trường log JSON / OTel span cần kiểm tra (`results/*.requests.jsonl`, `*.spans.jsonl`):**
  1. Gom nhóm theo `status` và `reason` (`provider_503`, `breaker_open`, `shed`, `tenant_rate_limit`) để xác định lỗi đến từ provider, gateway quá tải hay một tenant cụ thể.
  2. Lọc theo `tenant` (`app.tenant`) và đếm request/phút để phát hiện noisy neighbour hoặc tenant bị `429`.
  3. Kiểm tra `model` (`gen_ai.response.model`), `fallback` (tỉ lệ đổ sang `fallback-small`), `attempts` (`app.attempts`), và `ttft_ms` / `tpot_ms` để biết breaker đã mở hay retry đang làm phình tải.
  4. Dùng `correlation_id` (`trace_id`) truy vết span đầu-cuối trong hệ thống tracing.
- **Các bước giảm thiểu theo thứ tự:**
  1. **Cô lập lỗi provider (`reason = provider_503` / `504`):** kiểm tra health provider chính (`main-large`); nếu model chính lỗi > ngưỡng, xác nhận `CircuitBreaker` đã chuyển `open` và traffic đã đổ sang `fallback_model` (`fallback-small`). Nếu chưa tự bật fallback, ép cấu hình chuyển hướng sang `fallback-small`.
  2. **Kiểm tra quá tải cục bộ hoặc noisy neighbour (`reason = shed` / `tenant_rate_limit` hoặc `429`):** xem `tenant` chiếm tải cao nhất; hạ `tenant_rate_per_s` / `tenant_burst` riêng cho tenant gây nhiễu (hoặc tách API key nếu dính `429` ITPM ở provider).
  3. **Bảo vệ SLO TTFT cho phần lưu lượng sống sót:** tạm hạ `max_inflight` (vd từ `10` xuống `8`) để xả tải nhanh (`503`), ngăn hàng đợi phình làm hỏng TTFT của các tenant còn lại.
  4. **Kiểm tra thay đổi gần nhất:** nếu sự cố trùng thời điểm vừa deploy `policy.py` hoặc gateway, rollback ngay về bản ổn định trước đó và rút node lỗi khỏi cân bằng tải thông qua `/readyz`.
- **Điều kiện escalate:** Sau **15 phút** giảm thiểu mà tỉ lệ lỗi vẫn > 5% hoặc `fallback-small` cũng lỗi/hết slot (hoặc cả hai provider đều `breaker_open`), escalate lên **SRE Lead** và **AI Platform/Vendor On-call**; mở kênh phối hợp với CSKH Lead nếu `budget_consumed > 5%`.
- **Điều kiện đóng cảnh báo:** Cửa sổ ngắn 5 phút và cửa sổ dài 60 phút đều hạ xuống dưới ngưỡng `14.4×` burn rate, `success_rate ≥ 0.99`, `p95 TTFT ≤ 800 ms` duy trì ổn định tối thiểu 15 phút và ghi nhận ticket tạo postmortem.

**E3.** Postmortem sự cố `fast_burn` (≤ 1 trang):

- **Tóm tắt:** Vào phút thứ `7800` (Ngày 6, 10:00 ICT) trong kịch bản mô phỏng 30 ngày (`results/alerts.json`), hệ thống AI gateway gặp sự cố `fast_burn` kéo dài **60 phút** với tỉ lệ lỗi trung bình **25%** (`error_ratio = 0.25`). Cảnh báo `page-fast` kích hoạt sau **34 phút** và hệ thống tự phục hồi vào phút `7860`.
- **Tác động:** Tiêu thụ **`4.66%` (`0.0466`)** tổng error budget 30 ngày chỉ trong 1 giờ. Khoảng 25% lượt chat CSKH trong khung giờ cao điểm ban ngày gặp lỗi thay vì nhận câu trả lời từ model.
- **Timeline (theo phút mô phỏng trong `results/alerts.json`):**
  - `T+0m` (phút `7800`, 10:00): Tỉ lệ lỗi nhảy từ nền `0.1%` lên `25%` (`error_ratio = 0.25`).
  - `T+34m` (phút `7834`, 10:34): Cả cửa sổ 60 phút và 5 phút cùng vượt burn rate `14.4×`; rule `page-fast` bắn trang báo on-call.
  - `T+35m–55m`: On-call kiểm tra log `status`/`reason`, xác nhận lỗi từ upstream provider và áp dụng fallback/giới hạn tải.
  - `T+60m` (phút `7860`, 11:00): Tỉ lệ lỗi trở về mức nền `0.1%`; cửa sổ ngắn 5 phút hạ nhiệt nhanh sau đó.
- **Nguyên nhân gốc giả định (không đổ lỗi):** Suất lỗi 25% xảy ra trên model chính `main-large` (tương ứng sự cố suy giảm cụm decode phía provider hoặc nghẽn cục bộ khiến 1/4 số lượt gọi thất bại), trong khi cơ chế retry tối đa 3 lần làm giảm tỉ lệ lỗi cảm nhận nhưng chưa kích hoạt chuyển hẳn sang `fallback-small` do các lỗi không luôn liên tiếp nhau để chạm ngưỡng breaker cố định (`5` lỗi liên tiếp), dẫn đến vẫn đốt budget ở cửa sổ 1 giờ.
- **Điều làm tốt:** Hệ thống cảnh báo đa cửa sổ (`page-fast`) đã phát hiện chính xác sự cố thực mà không phát sinh bất kỳ cảnh báo giả nào suốt 30 ngày (`noise_pages = 0`) và bỏ qua hoàn toàn nhiễu ngắn (`blip` 3 phút).
- **Điều cần cải thiện:** Thời gian từ lúc khởi phát đến khi page là **34 phút** (do phải đợi tích lũy đủ tỉ lệ lỗi trên cửa sổ dài 60 phút ở mức lỗi 25%); đồng thời circuit breaker đếm lỗi liên tiếp chưa nhạy với kịch bản "grey failure" (lỗi rải rác 25% nhưng không liên tiếp 5 lần).
- **Action items:**
  1. Bổ sung rule theo dõi suy giảm từng phần (hoặc rolling-window error-rate breaker bên cạnh consecutive-failure breaker) để tự chuyển bớt traffic sang `fallback-small` khi lỗi > 10% trong 1 phút — **Owner:** Gateway Team · **Ưu tiên:** P1 · **Hạn:** T+7 ngày.
  2. Tự động hóa bước kiểm tra `reason`/`tenant` thành truy vấn mẫu gắn kèm link ngay trong thông điệp page `page-fast` để rút ngắn MTTD/MTTR — **Owner:** SRE On-call · **Ưu tiên:** P2 · **Hạn:** T+14 ngày.

## Ghi chú dùng AI

- **Công cụ sử dụng:** Trợ lý AI tích hợp trong IDE (chế độ lập kế hoạch và thực thi mã nguồn).
- **Phạm vi hỗ trợ:** Phân tích cấu trúc harness (`vlab/`, `lab.py`, `labkit/`), gợi ý cấu trúc triển khai các hook trong `submission/policy.py`, cấu hình 3 luật trong `submission/alerts.json`, và hỗ trợ biên tập cấu trúc báo cáo `submission/REPORT.md`.
- **Kiểm chứng thực tế:** Tự chạy kiểm tra môi trường (`py check_setup.py`), tự chạy từng mốc trước/sau (`results/before/*` và `py lab.py all`), viết script Python kiểm tra chéo p95 TTFT từ `results/baseline.requests.jsonl` khớp `results/baseline.json`, đối chiếu trực tiếp toàn bộ con số trong báo cáo với các tệp JSON/CSV sinh ra trong `results/`, và kiểm tra hình thức bằng `py -m labkit`. Không có API key hay thông tin nhạy cảm nào được đưa vào prompt.
