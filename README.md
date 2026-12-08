# Firehose throttle lab

![Firehose Throttle Lab Dashboard](./firehose-throttle-lab.png)

A local dashboard that sends synthetic rows to an Amazon Data Firehose **Direct PUT** stream at a rate you control, so you can watch how and when the stream throttles. Live per-second results, CloudWatch history and past runs appear side by side.

It was built to size the rate limiting for an event pipeline that writes to Iceberg through Firehose. The payloads match that pipeline's row shape, but any Direct PUT stream works.

## Quick start

Requires Node 20.12+ (uses `util.parseEnv`).

```sh
cp .env.example .env      # then fill in AWS_ACCESS_KEY_ID / AWS_SECRET_ACCESS_KEY
npm install
npm start                 # http://localhost:4747
```

- The server only listens on `127.0.0.1`.
- `.env` is re-read every few seconds, so you can add or rotate keys without restarting.
- To use a named profile, choose **AWS profile** in the UI. For SSO profiles, run `aws sso login --profile <name>` first.

### IAM permissions

| Action | Used for |
|---|---|
| `firehose:PutRecord`, `firehose:PutRecordBatch` | Sending data |
| `firehose:ListDeliveryStreams`, `firehose:DescribeDeliveryStream` | Stream picker and details |
| `cloudwatch:GetMetricData` | CloudWatch chart and limits |

Scope the Firehose actions to the test stream's ARN if you can.

## What it does

### Sending

- **API:** `PutRecord`, one record per call (the default), or `PutRecordBatch`, up to 500 records or 4 MiB per call. Both count against the stream's shared **1,000 calls/s** limit. PutRecord above ~1,000 records/s throttles on calls before it reaches the byte limit.
- **Rate unit:** records/s (up to 3,000) or MiB/s (up to 50). The tiles, live chart and CloudWatch chart all follow the chosen unit.
- **Rate control:** a fixed target or a ramp, changeable while a run is going. There are two pacing modes:
  - **Smooth:** a token bucket that spreads sends evenly through each second.
  - **1 s window:** the full budget is released at the start of each second and spent at once, the way a per-second semaphore budget behaves.
- **No SDK retries:** the client uses `maxAttempts: 1`, so throttling shows up exactly as Firehose returns it.
- **Optional resend:** failed records are resent ahead of new data, out of the same budget.
- **Optional 1 KiB minimum charge per record:** in MiB/s mode, each record is charged at least 1 KiB against the budget.
- **Payload:** rows tagged `topic = firehose-throttle-test` and `resource_identifier = <run id>`, so test rows are easy to find and delete downstream.

### Watching

- **Live view:** the tiles show target, sent, accepted, throttled %, p95 latency and calls in flight. A stacked per-second chart shows accepted, throttled and other failures, with a throttled-share line under it.
- **Outcomes:** every record is counted as accepted, throttled (`ServiceUnavailableException`, for a single record or a whole call) or another failure.
- **CloudWatch:** per-minute `IncomingBytes`/`IncomingRecords` and `ThrottledRecords` over a range from 15 minutes to 14 days, or a custom range, drawn against the stream's real `BytesPerSecondLimit`, `RecordsPerSecondLimit` and `PutRequestsPerSecondLimit`.
- **Past runs:** each run's settings, peaks and totals are saved to `runs.json` (local only, gitignored). **View** opens that run's window in the CloudWatch chart.

### Reading the numbers

- CloudWatch uses 1-minute buckets and counts only **accepted** bytes. A short run, or one that only partly covers a minute, reads lower than its target.
- Metrics arrive 1–3 minutes late.
- The live chart counts each call in the second it **completed**. When Firehose lets a burst through and then rejects the next one, the bars swing up and down even though the sending rate is flat.

### Throughput headroom

One Node process using AWS SDK v3 made about 8,000 PutRecord calls/s against a local mock, at around 1.25 cores (Apple M2 Max), and held 3,000/s with about 160 calls in flight. Against real AWS, calls in flight ≈ rate × latency. If the **Sent** tile warns that it is at the cap, raise **Max in-flight** (up to 2,000).

## Safety rails

- Runs auto-stop after a set time: 120 s by default, 15 minutes at most.
- Target rates are capped at 50 MiB/s and 3,000 records/s.
- The dashboard won't send to a stream whose name contains `prod` unless you tick the override.

## Secrets

- AWS keys live only in `.env`, which is gitignored. `.env.example` lists the variable names and must never hold real values.
- `runs.json` holds stream names and run history. It is gitignored as well.
- Before pushing, check with `git status`, and run a secret scanner such as `gitleaks detect` if you have one.

## Testing without AWS

Set `FIREHOSE_ENDPOINT=http://127.0.0.1:<port>` to send to a local mock that speaks the Firehose JSON 1.1 protocol. Use dummy `AWS_ACCESS_KEY_ID` and `AWS_SECRET_ACCESS_KEY` values with it. This is for local development only.
