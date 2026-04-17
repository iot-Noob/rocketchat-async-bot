from rocketchat_API.rocketchat import RocketChat
from dotenv import load_dotenv
import os
import asyncio
import urllib3
import logging
import random
import time
from typing import Optional, Set
from collections import deque
from functools import partial
from pydantic_settings import BaseSettings, SettingsConfigDict
from pydantic import Field, HttpUrl

# Prometheus metrics (optional - comment if not using)
try:
    from prometheus_client import Counter, Gauge, Histogram
    MESSAGES_PROCESSED = Counter('bot_messages_processed', 'Messages processed')
    MESSAGES_DROPPED = Counter('bot_messages_dropped', 'Messages dropped due to full queue')
    QUEUE_SIZE = Gauge('bot_queue_size', 'Current queue size')
    POLL_LATENCY = Histogram('bot_poll_latency_seconds', 'Polling latency')
    PROCESSING_TIME = Histogram('bot_processing_seconds', 'Message processing time')
    ERROR_COUNT = Counter('bot_errors_total', 'Total errors')
    METRICS_AVAILABLE = True
except ImportError:
    METRICS_AVAILABLE = False
    # Dummy metrics
    class DummyMetric:
        def inc(self, *args, **kwargs): pass
        def observe(self, *args, **kwargs): pass
        def set(self, *args, **kwargs): pass
    
    MESSAGES_PROCESSED = DummyMetric()
    MESSAGES_DROPPED = DummyMetric()
    QUEUE_SIZE = DummyMetric()
    POLL_LATENCY = DummyMetric()
    PROCESSING_TIME = DummyMetric()
    ERROR_COUNT = DummyMetric()

urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)
load_dotenv()

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)

class BotConfig(BaseSettings):
    """Bot configuration with validation"""
    username: str = Field(..., min_length=1)
    password: str = Field(..., min_length=6)
    server_url: HttpUrl = Field(...)
    ssl_verify: bool = Field(default=False)
    max_queue_size: int = Field(default=1000, ge=1, le=10000)
    poll_interval: float = Field(default=3.0, ge=0.5, le=30.0)
    api_timeout: int = Field(default=30, ge=5, le=120)
    
    model_config = SettingsConfigDict(
        env_file=".env",
        env_prefix="ROCKET_",
        extra="ignore",
        validate_default=True,
    )

class AsyncMessageBot:
    def __init__(self, **config):
        self.config = BotConfig(**config)
        self.wl = asyncio.Lock()
        self._stop_event = asyncio.Event()
        self.msgqueue = asyncio.Queue(maxsize=self.config.max_queue_size)
        self.worker_task: Optional[asyncio.Task] = None
        self.is_running: bool = False
        self._restart_count: int = 0
        self._last_crash_time: float = 0
        self.rocket = None
        
        # ✅ LRU Deduplication (fixed)
        self._processed_ids = deque(maxlen=10000)
        self._processed_set: Set[str] = set()
        
        # Rate limiting
        self._rate_limiter = asyncio.Semaphore(10)
        self._last_api_call = 0
        
        logger.info(f"Bot initialized for user: {self.config.username}")
    
    # ✅ Async initialization (fixed)
    async def initialize(self):
        """Async initialization - call this before starting"""
        self.rocket = await asyncio.to_thread(
            RocketChat,
            user=self.config.username,
            password=self.config.password,
            server_url=str(self.config.server_url),
            ssl_verify=self.config.ssl_verify,
            timeout=self.config.api_timeout
        )
        
        me = await asyncio.to_thread(self.rocket.me)
        self.bot_id = me['_id']
        self.bot_username = me['username']
        
        logger.info(f"✅ Bot connected as: {self.bot_username} (ID: {self.bot_id})")
        return self
    
    async def _ensure_connection(self, retries: int = 3) -> None:
        """Lazy connection with retry and health check."""
        for attempt in range(retries):
            try:
                if self.rocket is None:
                    await self.initialize()
                
                await asyncio.to_thread(self.rocket.me)
                return
                
            except Exception as e:
                if attempt == retries - 1:
                    raise ConnectionError(f"Failed to connect: {e}")
                
                backoff = 2 ** attempt
                logger.warning(f"Connection attempt {attempt + 1} failed, retrying in {backoff}s")
                await asyncio.sleep(backoff)
                self.rocket = None
    
    async def _rate_limited_call(self, func, *args, **kwargs):
        """Rate-limited API call with retry."""
        async with self._rate_limiter:
            now = asyncio.get_event_loop().time()
            elapsed = now - self._last_api_call
            if elapsed < 1.0:
                await asyncio.sleep(1.0 - elapsed)
            
            for attempt in range(3):
                try:
                    result = await asyncio.to_thread(func, *args, **kwargs)
                    self._last_api_call = asyncio.get_event_loop().time()
                    return result
                except Exception as e:
                    if attempt == 2:
                        raise
                    await asyncio.sleep(2 ** attempt)
    
    async def _poll_loop(self):
        """Continuous polling with rate limiting."""
        while not self._stop_event.is_set():
            try:
                async with self._rate_limiter:
                    start = time.monotonic()
                    await self._poll_messages()
                    POLL_LATENCY.observe(time.monotonic() - start)
            except Exception as e:
                logger.error(f"Poll loop error: {e}")
                ERROR_COUNT.inc()
            
            await asyncio.sleep(self.config.poll_interval)
    
    async def _poll_messages(self):
        """Fetch messages and add to queue."""
        try:
            await self._ensure_connection()
            
            data = await self._rate_limited_call(self.rocket.rooms_get)
            rooms = data.get("update", [])
            
            for room in rooms:
                if room.get('t') != 'd':
                    continue
                
                last_msg = room.get("lastMessage")
                if not last_msg:
                    continue
                
                msg_id = last_msg.get("_id")
                
                if msg_id in self._processed_set:
                    continue
                
                self._processed_ids.append(msg_id)
                self._processed_set.add(msg_id)
                
                # Cleanup LRU
                if len(self._processed_set) > 10000:
                    oldest = self._processed_ids.popleft()
                    self._processed_set.discard(oldest)
                
                # Skip bot's own messages
                if last_msg.get("u", {}).get("_id") == self.bot_id:
                    continue
                
                message_item = {
                    "room_id": last_msg.get("rid"),
                    "user_id": last_msg.get("u", {}).get("_id"),
                    "username": last_msg.get("u", {}).get("username"),
                    "message": last_msg.get("msg", ""),
                    "attachments": last_msg.get("attachments", []),
                    "message_id": msg_id
                }
                
                if not message_item["room_id"] or not message_item["user_id"]:
                    continue
                
                # Queue with backpressure
                try:
                    self.msgqueue.put_nowait(message_item)
                    QUEUE_SIZE.set(self.msgqueue.qsize())
                    logger.debug(f"Queued from {message_item['username']}")
                except asyncio.QueueFull:
                    MESSAGES_DROPPED.inc()
                    logger.warning(f"Queue full, dropping message {msg_id}")
                    
        except Exception as e:
            logger.error(f"Poll failed: {e}")
            ERROR_COUNT.inc()
    
    async def _process_loop(self):
        """Continuous processing loop."""
        while not self._stop_event.is_set():
            try:
                await self._process_queue()
            except Exception as e:
                logger.error(f"Process loop error: {e}")
                ERROR_COUNT.inc()
            await asyncio.sleep(0.01)
    
    async def _process_queue(self):
        """Process queued messages with batching."""
        batch = []
        
        for _ in range(10):
            try:
                msg = await asyncio.wait_for(self.msgqueue.get(), timeout=0.01)
                batch.append(msg)
            except asyncio.TimeoutError:
                break
        
        if batch:
            for msg in batch:
                with PROCESSING_TIME.time():
                    try:
                        await self._handle_message(msg)
                        MESSAGES_PROCESSED.inc()
                    except Exception as e:
                        logger.error(f"Message handling failed: {e}")
                        ERROR_COUNT.inc()
                    finally:
                        self.msgqueue.task_done()
                        QUEUE_SIZE.set(self.msgqueue.qsize())
    
    async def _handle_message(self, msg: dict):
        """Process individual message."""
        room_id = msg.get("room_id")
        username = msg.get("username")
        message_text = msg.get("message", "")
        attachments = msg.get("attachments", [])
        
        if attachments:
            logger.info(f"📄 Print request from {username}: {len(attachments)} file(s)")
            reply_text = f"🖨️ Received {len(attachments)} file(s). Printing..."
        else:
            if not message_text.strip():
                return
            logger.info(f"💬 Message from {username}: {message_text[:50]}")
            reply_text = f"Echo: {message_text}"
        
        await self.send_message(room_id, reply_text)
    
    async def send_message(self, channel: str, text: str) -> bool:
        """Send message with retry."""
        await self._ensure_connection()
        
        try:
            result = await self._rate_limited_call(
                self.rocket.chat_post_message,
                text=text,
                room_id=channel
            )
            return result and result.get('success', False)
        except Exception as e:
            logger.error(f"Send failed: {e}")
            return False
    
    async def _run_worker(self) -> None:
        """Worker wrapper with crash recovery."""
        try:
            poll_task = asyncio.create_task(self._poll_loop())
            process_task = asyncio.create_task(self._process_loop())
            await asyncio.gather(poll_task, process_task)
        except asyncio.CancelledError:
            logger.info("Worker cancelled")
        except Exception as e:
            self._restart_count += 1
            self._last_crash_time = time.monotonic()
            logger.error(f"Worker crashed (#{self._restart_count}): {e}", exc_info=True)
            raise
        finally:
            self.is_running = False
    
    def _on_worker_exit(self, task: asyncio.Task):
        """Sync callback - spawn async cleanup."""
        asyncio.create_task(self._cleanup_and_restart(task))
    
    async def _cleanup_and_restart(self, task: asyncio.Task):
        """Cleanup with exponential backoff + jitter + max retries."""
        async with self.wl:
            if self.worker_task is task:
                self.worker_task = None
            
            should_restart = not self._stop_event.is_set() and task.exception()
            restart_count = self._restart_count
        
        if should_restart:
            if restart_count > 10:
                logger.critical("Worker crashed 10 times, giving up")
                return
            
            backoff = min(2 ** restart_count, 60)
            jitter = random.uniform(0, backoff * 0.1)
            total_backoff = backoff + jitter
            
            logger.info(f"Restarting worker in {total_backoff:.1f}s (attempt #{restart_count})")
            await asyncio.sleep(total_backoff)
            await self.start_worker()
    
    async def start_worker(self) -> None:
        """Start worker with crash protection."""
        async with self.wl:
            if self.worker_task and not self.worker_task.done():
                raise RuntimeError("Worker already running")
            
            # Ensure connection before starting
            await self._ensure_connection()
            
            self._stop_event.clear()
            self.is_running = True
            self._restart_count = 0
            
            self.worker_task = asyncio.create_task(self._run_worker())
            self.worker_task.set_name(f"Worker-{self.config.username}")
            self.worker_task.add_done_callback(
                partial(self._on_worker_exit, task=self.worker_task)
            )
            
            logger.info("✅ Worker started")
    
    async def stop_worker(self, drain_queue: bool = True, timeout: int = 30):
        """Graceful shutdown with queue draining."""
        logger.info("🛑 Stopping worker...")
        
        # Stop accepting new messages
        self._stop_event.set()
        self.is_running = False
        
        # Drain queue if requested
        if drain_queue and self.msgqueue.qsize() > 0:
            logger.info(f"Draining {self.msgqueue.qsize()} queued messages...")
            try:
                await asyncio.wait_for(self.msgqueue.join(), timeout=timeout)
            except asyncio.TimeoutError:
                logger.warning(f"Timeout, {self.msgqueue.qsize()} messages left unprocessed")
        
        # Cancel worker task
        if self.worker_task and not self.worker_task.done():
            self.worker_task.cancel()
            try:
                await asyncio.wait_for(self.worker_task, timeout=5)
            except (asyncio.CancelledError, asyncio.TimeoutError):
                pass
        
        logger.info("✅ Shutdown complete")
    
    async def health_check(self) -> dict:
        """Health check endpoint."""
        async with self.wl:
            return {
                'running': self.is_running and self.worker_task and not self.worker_task.done(),
                'queue_size': self.msgqueue.qsize(),
                'max_queue': self.config.max_queue_size,
                'restart_count': self._restart_count,
                'processed_count': len(self._processed_set),
                'uptime': time.monotonic() - self._last_crash_time if self._last_crash_time else 0
            }

async def main():
    bot = AsyncMessageBot(
        username=os.getenv("ROCKET_USERNAME", os.getenv("username")),
        password=os.getenv("ROCKET_PASSWORD", os.getenv("password")),
        server_url=os.getenv("ROCKET_SERVER_URL", os.getenv("server_url"))
    )
    
    # Async initialization
    await bot.initialize()
    await bot.start_worker()
    
    try:
        # Keep running
        await asyncio.Event().wait()
    except KeyboardInterrupt:
        logger.info("\n⚠️ Shutting down...")
        await bot.stop_worker()

if __name__ == "__main__":
    asyncio.run(main())