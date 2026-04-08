"""
Unit tests for Scheduler Main (SchedulerServiceManager).
"""

import asyncio
import signal
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from reinvention_ai_control_tower.scheduler_main import (
    SchedulerServiceManager,
    main,
)


class TestSchedulerServiceManagerInit:
    """Tests for SchedulerServiceManager initialization."""

    def test_initialization(self):
        """Initializes with default values."""
        manager = SchedulerServiceManager()

        assert manager.health_monitor is None
        assert manager.pattern_detector is None
        assert manager._tasks == []
        assert not manager._shutdown_event.is_set()


class TestSchedulerServiceManagerStop:
    """Tests for stopping the service manager."""

    @pytest.mark.asyncio
    async def test_stop_all_services(self):
        """Stops all services cleanly."""
        manager = SchedulerServiceManager()
        manager.health_monitor = AsyncMock()
        manager.pattern_detector = MagicMock()
        manager.pattern_detector.scheduler = MagicMock()

        # Create a real task that we can track
        async def dummy_task():
            await asyncio.sleep(100)

        task = asyncio.create_task(dummy_task())
        manager._tasks = [task]

        await manager.stop()

        assert manager._shutdown_event.is_set()
        manager.health_monitor.stop.assert_called_once()
        manager.pattern_detector.scheduler.shutdown.assert_called_once_with(wait=False)
        assert task.cancelled() or task.done()

    @pytest.mark.asyncio
    async def test_stop_handles_health_monitor_error(self):
        """Handles error when stopping health monitor."""
        manager = SchedulerServiceManager()
        manager.health_monitor = AsyncMock()
        manager.health_monitor.stop.side_effect = Exception("Stop error")
        manager.pattern_detector = None

        # Should not raise
        await manager.stop()

        assert manager._shutdown_event.is_set()

    @pytest.mark.asyncio
    async def test_stop_handles_pattern_detector_error(self):
        """Handles error when stopping pattern detector."""
        manager = SchedulerServiceManager()
        manager.health_monitor = None
        manager.pattern_detector = MagicMock()
        manager.pattern_detector.scheduler.shutdown.side_effect = Exception("Stop error")

        # Should not raise
        await manager.stop()

        assert manager._shutdown_event.is_set()

    @pytest.mark.asyncio
    async def test_stop_cancels_pending_tasks(self):
        """Cancels pending tasks during shutdown."""
        manager = SchedulerServiceManager()
        manager.health_monitor = None
        manager.pattern_detector = None

        # Create a real task that we can cancel
        async def long_running():
            await asyncio.sleep(100)

        task = asyncio.create_task(long_running())
        manager._tasks = [task]

        await manager.stop()

        assert task.cancelled() or task.done()

    @pytest.mark.asyncio
    async def test_stop_with_no_services(self):
        """Handles stop when no services are initialized."""
        manager = SchedulerServiceManager()
        manager.health_monitor = None
        manager.pattern_detector = None
        manager._tasks = []

        # Should not raise
        await manager.stop()

        assert manager._shutdown_event.is_set()


class TestSchedulerServiceManagerHandleSignal:
    """Tests for signal handling."""

    @pytest.mark.asyncio
    async def test_handle_signal_initiates_shutdown(self):
        """Signal handler initiates graceful shutdown."""
        manager = SchedulerServiceManager()

        with patch.object(manager, "stop", new_callable=AsyncMock) as mock_stop:
            await manager._handle_signal(signal.SIGTERM)

            mock_stop.assert_called_once()

    @pytest.mark.asyncio
    async def test_handle_sigint(self):
        """Handles SIGINT signal."""
        manager = SchedulerServiceManager()

        with patch.object(manager, "stop", new_callable=AsyncMock) as mock_stop:
            await manager._handle_signal(signal.SIGINT)

            mock_stop.assert_called_once()


class TestSchedulerServiceManagerRunServices:
    """Tests for running individual services."""

    @pytest.mark.asyncio
    async def test_run_health_monitor(self):
        """Runs health monitor service."""
        manager = SchedulerServiceManager()
        manager.health_monitor = AsyncMock()
        manager._shutdown_event = asyncio.Event()

        # Set shutdown event immediately to prevent blocking
        manager._shutdown_event.set()

        await manager._run_health_monitor()

        manager.health_monitor._start_scheduler.assert_called_once()

    @pytest.mark.asyncio
    async def test_run_health_monitor_error(self):
        """Raises error when health monitor fails."""
        manager = SchedulerServiceManager()
        manager.health_monitor = AsyncMock()
        manager.health_monitor._start_scheduler.side_effect = Exception("Health error")

        with pytest.raises(Exception, match="Health error"):
            await manager._run_health_monitor()

    @pytest.mark.asyncio
    async def test_run_pattern_detector(self):
        """Runs pattern detector service."""
        manager = SchedulerServiceManager()
        manager.pattern_detector = MagicMock()
        manager.pattern_detector.scheduler = MagicMock()
        manager.pattern_detector.scheduler.get_jobs.return_value = []
        manager._shutdown_event = asyncio.Event()

        # Set shutdown event immediately to prevent blocking
        manager._shutdown_event.set()

        await manager._run_pattern_detector()

        manager.pattern_detector.scheduler.start.assert_called_once()

    @pytest.mark.asyncio
    async def test_run_pattern_detector_error(self):
        """Raises error when pattern detector fails."""
        manager = SchedulerServiceManager()
        manager.pattern_detector = MagicMock()
        manager.pattern_detector.scheduler.start.side_effect = Exception("Pattern error")

        with pytest.raises(Exception, match="Pattern error"):
            await manager._run_pattern_detector()


class TestSchedulerServiceManagerStart:
    """Tests for starting the service manager."""

    @pytest.mark.asyncio
    async def test_start_initializes_services(self):
        """Start initializes both services."""
        manager = SchedulerServiceManager()

        with patch(
            "reinvention_ai_control_tower.scheduler_main.HealthMonitorService"
        ) as MockHealthMonitor:
            with patch(
                "reinvention_ai_control_tower.scheduler_main.PatternDetectorService"
            ) as MockPatternDetector:
                mock_health = MagicMock()
                mock_pattern = AsyncMock()
                mock_pattern.scheduler = MagicMock()
                mock_pattern.scheduler.get_jobs.return_value = []

                MockHealthMonitor.return_value = mock_health
                MockPatternDetector.return_value = mock_pattern

                # Create a task that stops the manager after a short delay
                async def stop_after_delay():
                    await asyncio.sleep(0.1)
                    await manager.stop()

                # Mock the service runners to complete immediately
                with patch.object(
                    manager, "_run_health_monitor", new_callable=AsyncMock
                ) as mock_run_health:
                    with patch.object(
                        manager, "_run_pattern_detector", new_callable=AsyncMock
                    ) as mock_run_pattern:
                        # Set shutdown event to trigger manager stop
                        async def set_shutdown():
                            await asyncio.sleep(0.05)
                            manager._shutdown_event.set()

                        asyncio.create_task(set_shutdown())

                        # Mock asyncio.wait to return immediately
                        with patch("asyncio.wait") as mock_wait:
                            # Create mock done tasks
                            mock_task = MagicMock()
                            mock_task.exception.return_value = None
                            mock_wait.return_value = ({mock_task}, set())

                            with patch("asyncio.get_running_loop") as mock_loop:
                                mock_loop.return_value = MagicMock()

                                await manager.start()

                assert manager.health_monitor is not None
                assert manager.pattern_detector is not None
                mock_pattern.initialize.assert_called_once()

    @pytest.mark.asyncio
    async def test_start_handles_task_failure(self):
        """Handles task failure during start."""
        manager = SchedulerServiceManager()

        with patch(
            "reinvention_ai_control_tower.scheduler_main.HealthMonitorService"
        ) as MockHealthMonitor:
            with patch(
                "reinvention_ai_control_tower.scheduler_main.PatternDetectorService"
            ) as MockPatternDetector:
                mock_health = MagicMock()
                mock_pattern = AsyncMock()

                MockHealthMonitor.return_value = mock_health
                MockPatternDetector.return_value = mock_pattern

                with patch("asyncio.wait") as mock_wait:
                    # Create mock failed task
                    mock_task = MagicMock()
                    mock_task.exception.return_value = Exception("Task failed")
                    mock_task.get_name.return_value = "test_task"
                    mock_wait.return_value = ({mock_task}, set())

                    with patch.object(
                        manager, "stop", new_callable=AsyncMock
                    ) as mock_stop:
                        with patch("asyncio.get_running_loop") as mock_loop:
                            mock_loop.return_value = MagicMock()

                            await manager.start()

                            # Should call stop due to unexpected exit
                            mock_stop.assert_called()

    @pytest.mark.asyncio
    async def test_start_handles_cancelled_error(self):
        """Handles CancelledError during start."""
        manager = SchedulerServiceManager()

        with patch(
            "reinvention_ai_control_tower.scheduler_main.HealthMonitorService"
        ) as MockHealthMonitor:
            with patch(
                "reinvention_ai_control_tower.scheduler_main.PatternDetectorService"
            ) as MockPatternDetector:
                mock_health = MagicMock()
                mock_pattern = AsyncMock()

                MockHealthMonitor.return_value = mock_health
                MockPatternDetector.return_value = mock_pattern

                with patch("asyncio.wait") as mock_wait:
                    mock_wait.side_effect = asyncio.CancelledError()

                    with patch.object(
                        manager, "stop", new_callable=AsyncMock
                    ) as mock_stop:
                        with patch("asyncio.get_running_loop") as mock_loop:
                            mock_loop.return_value = MagicMock()

                            await manager.start()

                            mock_stop.assert_called_once()


class TestSchedulerServiceManagerMain:
    """Tests for main entry point."""

    @pytest.mark.asyncio
    async def test_main_starts_manager(self):
        """Main function starts the service manager."""
        with patch.object(
            SchedulerServiceManager, "start", new_callable=AsyncMock
        ) as mock_start:
            mock_start.return_value = None

            await main()

            mock_start.assert_called_once()

    @pytest.mark.asyncio
    async def test_main_handles_exception(self):
        """Main function handles exceptions and stops manager."""
        with patch.object(
            SchedulerServiceManager, "start", new_callable=AsyncMock
        ) as mock_start:
            with patch.object(
                SchedulerServiceManager, "stop", new_callable=AsyncMock
            ) as mock_stop:
                mock_start.side_effect = Exception("Fatal error")

                with pytest.raises(Exception, match="Fatal error"):
                    await main()

                mock_stop.assert_called_once()


class TestSchedulerServiceManagerIntegration:
    """Integration-like tests for service manager."""

    @pytest.mark.asyncio
    async def test_shutdown_event_stops_services(self):
        """Shutdown event properly signals all services to stop."""
        manager = SchedulerServiceManager()

        # Verify shutdown event is not set initially
        assert not manager._shutdown_event.is_set()

        # Set shutdown event
        manager._shutdown_event.set()

        # Verify it's set
        assert manager._shutdown_event.is_set()

    @pytest.mark.asyncio
    async def test_tasks_list_management(self):
        """Tasks are properly tracked in the tasks list."""
        manager = SchedulerServiceManager()

        # Initially empty
        assert manager._tasks == []

        # Add a mock task
        mock_task = MagicMock()
        manager._tasks.append(mock_task)

        assert len(manager._tasks) == 1
        assert mock_task in manager._tasks

    @pytest.mark.asyncio
    async def test_stop_with_completed_tasks(self):
        """Stop handles already completed tasks."""
        manager = SchedulerServiceManager()
        manager.health_monitor = None
        manager.pattern_detector = None

        # Create a mock task that's already done
        mock_task = MagicMock()
        mock_task.done.return_value = True
        manager._tasks = [mock_task]

        await manager.stop()

        # Should not try to cancel already done task
        mock_task.cancel.assert_not_called()
