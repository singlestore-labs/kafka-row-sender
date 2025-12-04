"""Base worker class for background processing."""

import logging
from abc import ABC, abstractmethod
from threading import Event, Thread


class BaseWorker(ABC):
    """
    Abstract base class for worker threads.

    Provides a common structure for background workers with a polling loop
    and graceful shutdown support.

    Parameters
    ----------
    name : str
        The name of the worker, used for logging and thread naming.
    stop_event : Event
        Threading event to signal the worker to stop.

    Attributes
    ----------
    _name : str
        The worker name.
    _stop_event : Event
        Event used to signal shutdown.
    _thread : Thread or None
        The underlying thread instance.
    _logger : logging.Logger
        Logger instance for this worker.
    """

    def __init__(self, name: str, stop_event: Event):
        self._name = name
        self._stop_event = stop_event
        self._thread: Thread | None = None
        self._logger = logging.getLogger(f"worker.{name}")

    @abstractmethod
    def _run_iteration(self) -> None:
        """
        Execute one iteration of the worker loop.

        Subclasses must implement this method to define the worker's
        main processing logic.
        """
        pass

    @abstractmethod
    def _get_poll_interval(self) -> float:
        """
        Return the poll interval for this worker in seconds.

        Returns
        -------
        float
            The interval in seconds between worker iterations.
        """
        pass

    def _run(self) -> None:
        """
        Run the main worker loop.

        Continuously executes iterations until the stop event is set,
        with error handling and configurable poll intervals.
        """
        self._logger.info(f"Worker {self._name} started")
        while not self._stop_event.is_set():
            try:
                self._run_iteration()
            except Exception as e:
                self._logger.exception(f"Error in worker iteration: {e}")

            # Wait with timeout to allow quick shutdown
            self._stop_event.wait(timeout=self._get_poll_interval())

        self._logger.info(f"Worker {self._name} stopped")

    def start(self) -> None:
        """
        Start the worker thread.

        Creates and starts a daemon thread that runs the worker loop.
        """
        self._thread = Thread(target=self._run, name=self._name, daemon=True)
        self._thread.start()

    def join(self, timeout: float | None = None) -> None:
        """
        Wait for the worker thread to complete.

        Parameters
        ----------
        timeout : float or None, optional
            Maximum time to wait in seconds, or None to wait indefinitely.
        """
        if self._thread:
            self._thread.join(timeout=timeout)
