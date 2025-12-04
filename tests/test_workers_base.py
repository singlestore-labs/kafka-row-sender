"""Unit tests for workers/base.py - BaseWorker class."""

import time
from threading import Event
from unittest.mock import MagicMock, patch

import pytest

from kafka_row_sender.workers.base import BaseWorker


class ConcreteWorker(BaseWorker):
    """Concrete implementation of BaseWorker for testing."""

    def __init__(
        self,
        name: str,
        stop_event: Event,
        poll_interval: float = 0.1,
        iteration_callback: MagicMock | None = None,
    ):
        super().__init__(name, stop_event)
        self._poll_interval = poll_interval
        self._iteration_callback = iteration_callback or MagicMock()
        self.iteration_count = 0

    def _run_iteration(self) -> None:
        self.iteration_count += 1
        self._iteration_callback()

    def _get_poll_interval(self) -> float:
        return self._poll_interval


class ErrorWorker(BaseWorker):
    """Worker that raises exceptions for testing error handling."""

    def __init__(self, name: str, stop_event: Event, error_on_iteration: int = 1):
        super().__init__(name, stop_event)
        self.iteration_count = 0
        self._error_on_iteration = error_on_iteration

    def _run_iteration(self) -> None:
        self.iteration_count += 1
        if self.iteration_count == self._error_on_iteration:
            raise RuntimeError("Test error")

    def _get_poll_interval(self) -> float:
        return 0.01


class TestBaseWorkerInit:
    """Tests for BaseWorker initialization."""

    def test_init_stores_name(self, stop_event: Event) -> None:
        """Test that worker stores the name."""
        worker = ConcreteWorker("test_worker", stop_event)
        assert worker._name == "test_worker"

    def test_init_stores_stop_event(self, stop_event: Event) -> None:
        """Test that worker stores the stop event."""
        worker = ConcreteWorker("test_worker", stop_event)
        assert worker._stop_event is stop_event

    def test_init_thread_is_none(self, stop_event: Event) -> None:
        """Test that thread is None initially."""
        worker = ConcreteWorker("test_worker", stop_event)
        assert worker._thread is None

    def test_init_creates_logger(self, stop_event: Event) -> None:
        """Test that worker creates a logger."""
        worker = ConcreteWorker("test_worker", stop_event)
        assert worker._logger is not None
        assert "worker.test_worker" in worker._logger.name


class TestBaseWorkerStart:
    """Tests for BaseWorker.start method."""

    def test_start_creates_thread(self, stop_event: Event) -> None:
        """Test that start creates a thread."""
        worker = ConcreteWorker("test_worker", stop_event)
        worker.start()

        assert worker._thread is not None
        assert worker._thread.name == "test_worker"
        assert worker._thread.daemon is True

        stop_event.set()
        worker.join(timeout=1.0)

    def test_start_thread_is_running(self, stop_event: Event) -> None:
        """Test that thread is running after start."""
        worker = ConcreteWorker("test_worker", stop_event)
        worker.start()

        assert worker._thread is not None
        assert worker._thread.is_alive()

        stop_event.set()
        worker.join(timeout=1.0)

    def test_start_runs_iterations(self, stop_event: Event) -> None:
        """Test that worker runs iterations after start."""
        callback = MagicMock()
        worker = ConcreteWorker(
            "test_worker", stop_event, poll_interval=0.01, iteration_callback=callback
        )
        worker.start()

        # Wait for at least one iteration
        time.sleep(0.1)
        stop_event.set()
        worker.join(timeout=1.0)

        assert worker.iteration_count > 0
        callback.assert_called()


class TestBaseWorkerRun:
    """Tests for BaseWorker._run method."""

    def test_run_loops_until_stop_event(self, stop_event: Event) -> None:
        """Test that _run loops until stop event is set."""
        worker = ConcreteWorker("test_worker", stop_event, poll_interval=0.01)
        worker.start()

        # Let it run for a bit
        time.sleep(0.1)
        iterations_before_stop = worker.iteration_count

        stop_event.set()
        worker.join(timeout=1.0)

        # Should have run multiple iterations
        assert iterations_before_stop > 0

    def test_run_handles_exceptions(self, stop_event: Event) -> None:
        """Test that _run handles exceptions and continues."""
        worker = ErrorWorker("test_worker", stop_event, error_on_iteration=1)
        worker.start()

        # Wait for several iterations
        time.sleep(0.1)
        stop_event.set()
        worker.join(timeout=1.0)

        # Should have continued running after the error
        assert worker.iteration_count > 1

    def test_run_respects_poll_interval(self, stop_event: Event) -> None:
        """Test that _run respects the poll interval."""
        worker = ConcreteWorker("test_worker", stop_event, poll_interval=0.05)
        worker.start()

        # Wait for roughly 0.15 seconds
        time.sleep(0.15)
        stop_event.set()
        worker.join(timeout=1.0)

        # Should have run approximately 3 iterations (0.15 / 0.05)
        # Allow for timing variance
        assert 2 <= worker.iteration_count <= 5


class TestBaseWorkerJoin:
    """Tests for BaseWorker.join method."""

    def test_join_waits_for_thread(self, stop_event: Event) -> None:
        """Test that join waits for thread to complete."""
        worker = ConcreteWorker("test_worker", stop_event, poll_interval=0.01)
        worker.start()

        stop_event.set()
        worker.join(timeout=1.0)

        assert worker._thread is not None
        assert not worker._thread.is_alive()

    def test_join_with_timeout(self, stop_event: Event) -> None:
        """Test join with timeout."""
        worker = ConcreteWorker("test_worker", stop_event, poll_interval=0.1)
        worker.start()

        # Join with short timeout without setting stop event
        start = time.time()
        worker.join(timeout=0.1)
        elapsed = time.time() - start

        # Should have timed out
        assert elapsed < 0.2
        assert worker._thread is not None
        assert worker._thread.is_alive()

        # Cleanup
        stop_event.set()
        worker.join(timeout=1.0)

    def test_join_when_thread_is_none(self, stop_event: Event) -> None:
        """Test join when thread hasn't been started."""
        worker = ConcreteWorker("test_worker", stop_event)
        # Should not raise
        worker.join(timeout=0.1)


class TestBaseWorkerAbstractMethods:
    """Tests for BaseWorker abstract methods."""

    def test_cannot_instantiate_base_worker(self, stop_event: Event) -> None:
        """Test that BaseWorker cannot be instantiated directly."""
        with pytest.raises(TypeError):
            BaseWorker("test", stop_event)  # type: ignore[abstract]

    def test_run_iteration_must_be_implemented(self, stop_event: Event) -> None:
        """Test that _run_iteration must be implemented."""

        class IncompleteWorker(BaseWorker):
            def _get_poll_interval(self) -> float:
                return 0.1

        with pytest.raises(TypeError):
            IncompleteWorker("test", stop_event)  # type: ignore[abstract]

    def test_get_poll_interval_must_be_implemented(self, stop_event: Event) -> None:
        """Test that _get_poll_interval must be implemented."""

        class IncompleteWorker(BaseWorker):
            def _run_iteration(self) -> None:
                pass

        with pytest.raises(TypeError):
            IncompleteWorker("test", stop_event)  # type: ignore[abstract]


class TestBaseWorkerLogging:
    """Tests for BaseWorker logging."""

    def test_logs_start_message(self, stop_event: Event) -> None:
        """Test that worker logs start message."""
        worker = ConcreteWorker("test_worker", stop_event)

        with patch.object(worker._logger, "info") as mock_info:
            worker.start()
            time.sleep(0.05)
            stop_event.set()
            worker.join(timeout=1.0)

            # Check that start message was logged
            calls = [str(c) for c in mock_info.call_args_list]
            assert any("started" in c for c in calls)

    def test_logs_stop_message(self, stop_event: Event) -> None:
        """Test that worker logs stop message."""
        worker = ConcreteWorker("test_worker", stop_event)

        with patch.object(worker._logger, "info") as mock_info:
            worker.start()
            time.sleep(0.05)
            stop_event.set()
            worker.join(timeout=1.0)

            # Check that stop message was logged
            calls = [str(c) for c in mock_info.call_args_list]
            assert any("stopped" in c for c in calls)

    def test_logs_exception_on_error(self, stop_event: Event) -> None:
        """Test that worker logs exceptions."""
        worker = ErrorWorker("test_worker", stop_event, error_on_iteration=1)

        with patch.object(worker._logger, "exception") as mock_exception:
            worker.start()
            time.sleep(0.1)
            stop_event.set()
            worker.join(timeout=1.0)

            mock_exception.assert_called()
