# aws-skeetbot

A serverless bot that automatically posts AWS service updates from the "What's New" RSS feed to BlueSky social network.

## Features

- 🤖 Automatic monitoring of AWS What's New RSS feed
- 🚀 Real-time posting to BlueSky
- 🧠 Plain-language summaries using Claude Opus 5.5
- ⚡ Serverless architecture using AWS Lambda
- 🔄 Scheduled execution via EventBridge

## Architecture

The solution uses several AWS services:
- AWS Lambda for serverless execution
- EventBridge for scheduled triggers
- Systems Manager Parameter Store for secure configuration
- CloudWatch for logging and monitoring

## Prerequisites

- AWS Account with administrative access
- [SAM CLI](https://docs.aws.amazon.com/serverless-application-model/latest/developerguide/serverless-sam-cli-install.html) installed
- BlueSky account and credentials
- Anthropic API key for Claude Opus 5.5

## Configuration

### Required Parameters

Set up the following parameters in AWS Systems Manager Parameter Store:

```sh
/skeetbot/SKEETBOT_USERNAME
/skeetbot/SKEETBOT_PASSWORD
/skeetbot/ANTHROPIC_API_KEY
```

## Setup

1. Set up the required SSM parameters in your AWS account as detailed in the previous section.

2. Install the SAM CLI if you haven't already:

```sh
brew install aws-sam-cli   # For macOS
# For other operating systems, see AWS SAM CLI documentation
```

## Deployment

Clone this repository:

```sh
git clone https://github.com/quinnypig/aws-skeetbot.git
cd aws-skeetbot
```

Build and deploy using SAM:

```sh
sam build --use-container
sam deploy
```

## How It Works
* The bot runs on a scheduled basis using AWS EventBridge
* Checks the AWS What's New RSS feed for new entries
* Posts new updates to BlueSky using the configured credentials
* Uses AWS Lambda for serverless execution

## Delivery and dependency updates

Skeetbot summarizes what changed for an AWS operator, including eligibility, preview status and pricing conditions when they matter. The offline replay in `scripts/replay_editorial.py` compares candidate drafts against archived Bluesky posts with shuffled A/B assignments. Its `prepare` and `draft` subcommands take saved feeds and never publish.

The scheduled poll emits `OldestPendingAge` in seconds using the enqueue time of the oldest pending announcement, including work waiting for a retry. A zero means the queue was observed empty. The CloudWatch alarm watches for a 15-minute backlog across two five-minute periods and treats missing measurements as a failure. Alarm and recovery notifications go to Switchboard.

Each announcement URL gets a DynamoDB row with its own Bluesky record key. Pending rows stay in the delivery index until Bluesky confirms publication. An interrupted worker can resume the saved draft after its lease expires, even after the announcement leaves the feed. Successful rows record the AT URI.

For the first upgrade from the GUID-only table, run `python -m scripts.backfill_delivery TABLE --apply` from the project root with the Lambda dependencies installed and AWS credentials for that table. Without `--apply` the command counts eligible URLs. Repeating it preserves existing rows.

Renovate updates `bot/requirements.in` and regenerates `bot/requirements.txt` with uv. Run the workflow's tests locally with:

```sh
PYTHONPATH=bot uv run --no-project --python 3.14 --with-requirements bot/requirements.txt --with 'moto[dynamodb]' -- python -m unittest discover -s tests
```

The delivery model in `tests/model` covers two workers, lease takeover, and a lost reply. Run `everystate -config tests/model/Delivery.cfg tests/model/Delivery.tla`. Setting `Stable = FALSE` demonstrates the duplicate record created by the legacy send path.

For rate-limit responses, the worker honors `Retry-After`, falling back to `ratelimit-reset` when no usable retry delay is supplied. It keeps a longer exponential backoff when needed. Run `everystate -config tests/model/RateLimit.cfg tests/model/RateLimit.tla` to check the retry deadline choices with bounded integer times and scaled backoffs. Setting `RespectReset = FALSE` demonstrates the early retry caused by ignoring the reset header. This model assumes a monotonic clock and does not cover clock skew, HTTP parsing, or competing workers; SDK-backed tests cover header parsing and saved-draft recovery.

## Troubleshooting
* Check CloudWatch Logs for execution details
* Verify SSM parameters are correctly set
* Ensure Lambda has appropriate IAM permissions

## Contributing
Contributions welcome! Please feel free to submit issues and pull requests.

## License
MIT License
