# aws-skeetbot

Skeetbot posts plain-language summaries of [AWS What's New](https://aws.amazon.com/about-aws/whats-new/recent/feed/) on Bluesky. Every minute, EventBridge invokes a Python 3.14 Lambda on arm64. Claude Opus 5.5 writes a short explanation of who can use each launch and under what conditions.

## Configuration and deployment

Install the [SAM CLI](https://docs.aws.amazon.com/serverless-application-model/latest/developerguide/serverless-sam-cli-install.html) and Docker. Store the Bluesky identifier, app password and Anthropic API key as SecureStrings in AWS Systems Manager Parameter Store in the stack's region.

| SAM parameter | Default path | Lambda variable |
| --- | --- | --- |
| `UsernameParameter` | `/skeetbot/SKEETBOT_USERNAME` | `SKEETBOT_USERNAME_PARAM` |
| `PasswordParameter` | `/skeetbot/SKEETBOT_PASSWORD` | `SKEETBOT_PASSWORD_PARAM` |
| `AnthropicKeyParameter` | `/skeetbot/ANTHROPIC_API_KEY` | `ANTHROPIC_API_KEY_PARAM` |

The Lambda role can call `ssm:GetParameter` on those three paths. If you customized a path, carry it forward as a SAM parameter override so the environment and IAM policy agree. Review the stack name and region in `samconfig.toml`. Deployment starts the schedule and can create real posts and billable requests.

```sh
sam validate --lint --region us-west-2
sam build --use-container
sam deploy --confirm-changeset
```

## Polling and delivery

The worker follows redirects and resolves relative links against the final feed URL. It limits downloads to 4 MiB, sets five-second network timeouts, and checks a twelve-second elapsed budget between chunks. A malformed entry is skipped. If a request fails or returns an unreadable feed, the worker attempts queued deliveries before reporting the error.

A warm worker skips parsing and enqueue lookups for identical feed content for up to ten minutes after successful ingestion. Every scheduled run still measures queue age and checks for due work unless the optional circuit breaker pauses delivery.

The worker loads credentials on demand and saves each draft before logging into Bluesky. The Anthropic client uses a 60-second timeout with SDK retries disabled. The worker leaves retries to the queue and stops claiming work when fewer than 90 seconds remain. If a create request returns a bad request or server error, the worker only acknowledges a recovered post after comparing the complete record.

The offline replay in `scripts/replay_editorial.py` compares candidate drafts against archived Bluesky posts with shuffled A/B assignments. Its `prepare` and `draft` subcommands take saved feeds and never publish.

The scheduled poll emits `OldestPendingAge` in seconds using the enqueue time of the oldest pending announcement, including work waiting for a retry. A zero means the queue was observed empty. The CloudWatch alarm watches for a 15-minute backlog across two five-minute periods and treats missing measurements as a failure. Alarm and recovery notifications go to Switchboard.

Each announcement URL gets a DynamoDB row with its own Bluesky record key. Pending rows stay in the delivery index until Bluesky confirms publication. An interrupted worker can resume the saved draft after its lease expires, even after the announcement leaves the feed. Successful rows record the AT URI.

For the first upgrade from the GUID-only table, run `python -m scripts.backfill_delivery TABLE --apply` from the project root with the Lambda dependencies installed and AWS credentials for that table. Without `--apply` the command counts eligible URLs. Repeating it preserves existing rows.

## Optional tracing

Trace export is off by default. To enable it, set `OtlpEndpoint` to your trusted HTTPS OTLP/HTTP base URL, `ServiceVersion` to the deployed commit SHA and `TelemetryScope` to your collector's routing scope. If the endpoint needs headers, `OtlpHeadersParameter` accepts an SSM String path containing OTLP headers. CloudFormation resolves the headers into the Lambda environment. Keep credentials out of the repository and restrict access to the stack and function configuration.

After a normal delivery, look for `skeetbot.deliver` under service `aws-skeetbot` with the deployed version and scope. The span carries a hashed announcement key and publication result or error type. It omits drafts, model inputs and exception messages. Idle polls emit no spans.

## Development

Install uv and pre-commit, then run `pre-commit install` and `pre-commit run --all-files` for the Python lint and format checks.

Renovate updates `bot/requirements.in` and regenerates `bot/requirements.txt` with uv. Run the test suite locally. It uses mocked services and requires no live credentials.

```sh
PYTHONPATH=bot uv run --no-project --python 3.14 --with-requirements bot/requirements.txt --with 'moto[dynamodb]' -- python -m unittest discover -s tests
```

The delivery model in `tests/model` covers two workers, lease takeover, and a lost reply. Run `everystate -config tests/model/Delivery.cfg tests/model/Delivery.tla`. Setting `Stable = FALSE` in a copy of the configuration demonstrates the duplicate record created by the legacy send path.

For rate-limit responses, the worker honors `Retry-After`, falling back to `ratelimit-reset` when no usable retry delay is supplied. It keeps a longer exponential backoff when needed. Run `everystate -config tests/model/RateLimit.cfg tests/model/RateLimit.tla` to check the retry deadline choices with bounded integer times and scaled backoffs. Setting `RespectReset = FALSE` demonstrates the early retry caused by ignoring the reset header. This model assumes a monotonic clock and does not cover clock skew, HTTP parsing, or competing workers. SDK-backed tests cover header parsing and saved-draft recovery.

## Troubleshooting
* Check CloudWatch Logs for execution details
* Verify SSM parameters are correctly set
* Ensure Lambda has appropriate IAM permissions

## Contributing
Contributions welcome! Please feel free to submit issues and pull requests.

## License
MIT License
