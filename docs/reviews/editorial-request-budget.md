# Editorial request budget

The Anthropic client's default network waits exceed the Lambda's execution budget. Choose an editorial latency budget and SDK retry policy before changing the worker. This finding comes from source and client configuration at revision `b4d0918`; it does not establish that a production timeout occurred.

## Current behavior

[`template.yaml`](../../template.yaml) limits the function to 200 seconds. [`bot/skeetbot.py`](../../bot/skeetbot.py) constructs `anthropic.Anthropic(api_key=...)` without timeout or retry overrides. The handler checks remaining invocation time before entering `deliver`, with a 20-second cutoff.

The pinned `anthropic==2.19.0` client defaults to `Timeout(connect=5.0, read=600, write=600, pool=600)` and two automatic retries. [`editorial.compose`](../../bot/editorial.py) calls synchronous, non-streaming `messages.create` without per-request options. A stalled response can therefore outlive the invocation. Lambda can terminate the worker before `deliver` handles the exception and schedules its normal retry. Lease expiry still permits recovery, but the remaining batch loses that invocation.

Reproduce the client configuration with the repository dependencies, without a network request or real API key:

```sh
uv run --no-project --python 3.14 --with-requirements bot/requirements.txt -- python -c 'import anthropic; client = anthropic.Anthropic(api_key="synthetic-test-key"); print(client.timeout, client.max_retries)'
```

The sampled production hour on December 10, 2026, from 02:20 to 03:20 UTC had zero Lambda errors and a maximum pending-delivery age of zero.

## Decision and implementation checks

Choose how long one editorial request may occupy a scheduled invocation and whether the SDK should retry it within that budget. Shorter waits can discard a generation that would eventually succeed; retry changes can affect paid requests. Queue retries already provide another opportunity after a failed generation.

The implementation should account for the remaining Lambda lifetime and reserve time to persist the queue outcome. An HTTPX socket timeout alone is not a total wall-clock deadline: multiple network phases and SDK retries can extend the request. Verify the chosen bound with a synthetic stalled transport and a context with little invocation time remaining, including the queue row's retry state and reuse of its record key.
