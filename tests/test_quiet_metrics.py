"""metrics.network_usage and metrics.noise_floor_interval_s: periodic writes a node can turn off."""

import sys
import threading
import types
from unittest.mock import MagicMock, patch

import pytest

sys.modules.setdefault("psutil", types.ModuleType("psutil"))

from repeater.data_acquisition.storage_collector import StorageCollector  # noqa: E402
from tests.test_engine import _make_config, _make_dispatcher  # noqa: E402


def _collector(metrics: dict) -> StorageCollector:
    with (
        patch("repeater.data_acquisition.storage_collector.SQLiteHandler"),
        patch("repeater.data_acquisition.storage_collector.RRDToolHandler"),
        patch("repeater.data_acquisition.storage_collector.NetworkUsageCollector") as usage,
        patch("repeater.data_acquisition.hardware_stats.HardwareStatsCollector"),
    ):
        collector = StorageCollector(
            config={"storage": {"storage_dir": "/tmp/openhop_repeater_test"}, "metrics": metrics}
        )
    collector._stats_stop_event.set()
    if collector._stats_thread is not None:
        collector._stats_thread.join(timeout=1)
    collector._stats_stop_event = threading.Event()
    collector._stats_thread = None
    collector._usage_class = usage
    return collector


def test_network_usage_is_on_by_default():
    collector = _collector({})
    assert collector.network_usage is not None
    collector.network_usage.start.assert_called_once()


def test_network_usage_can_be_turned_off():
    collector = _collector({"network_usage": False})
    assert collector.network_usage is None
    collector._usage_class.assert_not_called()


def _handler(metrics: dict | None):
    config = _make_config()
    if metrics is not None:
        config["metrics"] = metrics
    with (
        patch("repeater.engine.StorageCollector"),
        patch("repeater.engine.RepeaterHandler._start_background_tasks"),
    ):
        from repeater.engine import RepeaterHandler

        return RepeaterHandler(config, _make_dispatcher(), 0xAB)


@pytest.mark.parametrize(
    "metrics,interval",
    [
        (None, 30.0),
        ({}, 30.0),
        ({"noise_floor_interval_s": 300}, 300.0),
        ({"noise_floor_interval_s": 0}, 0.0),
        ({"noise_floor_interval_s": -5}, 0.0),
    ],
)
def test_noise_floor_interval(metrics, interval):
    assert _handler(metrics).noise_floor_interval == interval


@pytest.mark.asyncio
async def test_no_noise_floor_samples_when_off():
    handler = _handler({"noise_floor_interval_s": 0})
    handler.last_noise_measurement = 0.0
    handler._record_noise_floor_async = MagicMock(side_effect=AssertionError("sampled"))
    handler._record_crc_errors_async = MagicMock(side_effect=AssertionError("sampled"))
    handler.storage = None

    import asyncio

    task = asyncio.create_task(handler._background_timer_loop())
    await asyncio.sleep(0.05)
    task.cancel()
    try:
        await task
    except asyncio.CancelledError:
        pass
    handler._record_noise_floor_async.assert_not_called()
