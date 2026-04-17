# asyncBOt - High-Performance Rocket.Chat Asynchronous Bot

`asyncBOt` is a robust, production-ready asynchronous bot implementation for Rocket.Chat built on Python's `asyncio`. It is designed for high availability, throughput, and resilience, featuring automatic recovery, rate limiting, and optional Prometheus monitoring.

## 🚀 Features

- **Fully Asynchronous**: Non-blocking polling and message processing using `asyncio`.
- **Resilient Worker Architecture**: 
  - Automatic crash recovery with exponential backoff and jitter.
  - Periodic connection health checks and lazy reconnection.
- **Efficient Message Handling**: 
  - Queue-based architecture with backpressure control.
  - LRU-based message deduplication (prevents re-processing same messages).
  - Batching support for high-volume environments.
- **Enterprise Ready**:
  - Type-safe configuration via Pydantic.
  - Environment variable and `.env` support.
  - Detailed logging and error tracking.
- **Observability**: Built-in Prometheus metrics for monitoring queue health, latency, and throughput.
- **Rate Limiting**: Intelligent API call scheduling to respect server limits.

## 🛠 Tech Stack

- **Language**: Python 3.8+
- **Core Library**: `asyncio`
- **Rocket.Chat API**: `rocketchat_API`
- **Validation/Config**: `pydantic`, `pydantic-settings`
- **Monitoring**: `prometheus_client` (optional)
- **Environment**: `python-dotenv`

## 📋 Prerequisites

- Python 3.8 or higher.
- A Rocket.Chat account with bot permissions.
- Rocket.Chat server URL.

## ⚙️ Installation

1. **Clone the repository**:
   ```bash
   git clone <repo-url>
   cd asyncBOt
   ```

2. **Install dependencies**:
   ```bash
   pip install rocketchat_API python-dotenv pydantic pydantic-settings urllib3
   # Optional: for metrics
   pip install prometheus_client
   ```

## 🔧 Configuration

Create a `.env` file in the root directory or set the following environment variables:

| Variable | Description | Default |
| :--- | :--- | :--- |
| `ROCKET_USERNAME` | Rocket.Chat username | (Required) |
| `ROCKET_PASSWORD` | Rocket.Chat password | (Required) |
| `ROCKET_SERVER_URL` | Server URL (e.g., `https://chat.example.com`) | (Required) |
| `ROCKET_SSL_VERIFY` | Verify SSL certificate | `False` |
| `ROCKET_MAX_QUEUE_SIZE` | Maximum messages in processing queue | `1000` |
| `ROCKET_POLL_INTERVAL` | Polling interval in seconds | `3.0` |
| `ROCKET_API_TIMEOUT` | API request timeout in seconds | `30` |

## 🚀 Running the Bot

```bash
python asyncMessageBot.py
```

## 📈 Monitoring (Optional)

If `prometheus_client` is installed, the bot exposes the following metrics:
- `bot_messages_processed`: Total count of processed messages.
- `bot_messages_dropped`: Messages dropped due to queue congestion.
- `bot_queue_size`: Current size of the internal message queue.
- `bot_poll_latency_seconds`: Histogram of polling response times.
- `bot_processing_seconds`: Histogram of message handling duration.
- `bot_errors_total`: Total count of system errors.

## 🛠 Advanced Usage

### Customizing Message Logic
Modify the `_handle_message` method in `asyncMessageBot.py` to change how the bot responds to messages or handles attachments.

```python
async def _handle_message(self, msg: dict):
    # Your custom logic here
    pass
```

### Health Check
You can programmatically check the bot's health using the `health_check()` method, which returns a dictionary containing status, queue size, restart count, and uptime.