"""Coordinator for Grünbeck Cloud integration."""
from __future__ import annotations

import asyncio
from datetime import datetime, timedelta
import logging
from typing import Any

from pygruenbeck_cloud import PyGruenbeckCloud
from pygruenbeck_cloud.exceptions import (
    PyGruenbeckCloudConnectionClosedError,
    PyGruenbeckCloudConnectionError,
    PyGruenbeckCloudError,
    PyGruenbeckCloudResponseStatusError,
    PyGruenbeckCloudUpdateParameterError,
)
from pygruenbeck_cloud.models import Device

from homeassistant.config_entries import ConfigEntry
from homeassistant.const import CONF_PASSWORD, CONF_USERNAME
from homeassistant.core import (
    CALLBACK_TYPE,
    HomeAssistant,
    ServiceCall,
    ServiceResponse,
    callback,
)
from homeassistant.exceptions import HomeAssistantError
from homeassistant.helpers.event import async_track_time_interval
from homeassistant.helpers.update_coordinator import DataUpdateCoordinator, UpdateFailed
from homeassistant.util import dt as dt_util

from .const import (
    CONF_DEVICE_ID,
    CONF_PARAMETER_INTERVAL,
    CONF_REALTIME_INTERVAL,
    CONF_SCAN_INTERVAL,
    DEFAULT_PARAMETER_INTERVAL,
    DEFAULT_REALTIME_INTERVAL,
    DEFAULT_SCAN_INTERVAL,
    DOMAIN,
    REALTIME_MAX_DURATION,
    REALTIME_MIN_MESSAGES,
    SERVICE_PARAM_PARAMETER,
    SERVICE_PARAM_VALUE,
)

_LOGGER = logging.getLogger(__name__)


class GruenbeckCloudCoordinator(DataUpdateCoordinator[Device]):
    """Grünbeck Cloud Coordinator.

    Device infos (status, errors) are polled every ``scan_interval``.
    Parameters are fetched every ``parameter_interval``.
    Realtime values are fetched in short sessions every ``realtime_interval``:
    enter realtime mode, wait for the data messages, leave realtime mode again.
    Keeping the device permanently in realtime mode overloads its controller
    (e.g. firmware updates can not be installed).
    """

    config_entry: ConfigEntry

    def __init__(
        self,
        hass: HomeAssistant,
        config_entry: ConfigEntry,
    ) -> None:
        """Initialize Coordinator."""
        self.api = PyGruenbeckCloud(
            username=config_entry.data[CONF_USERNAME],
            password=config_entry.data[CONF_PASSWORD],
        )
        self.api.logger = _LOGGER
        self._device_id = config_entry.data[CONF_DEVICE_ID]

        options = config_entry.options
        self._realtime_interval = timedelta(
            minutes=options.get(CONF_REALTIME_INTERVAL, DEFAULT_REALTIME_INTERVAL)
        )
        self._parameter_interval = timedelta(
            hours=options.get(CONF_PARAMETER_INTERVAL, DEFAULT_PARAMETER_INTERVAL)
        )
        self._last_realtime: datetime | None = None
        self._last_parameters: datetime | None = None
        self._realtime_task: asyncio.Task[None] | None = None
        self._realtime_unsub: CALLBACK_TYPE | None = None
        self._realtime_data = asyncio.Event()
        self._realtime_ref: object | None = None
        self._realtime_messages = 0

        super().__init__(
            hass,
            _LOGGER,
            config_entry=config_entry,
            name=DOMAIN,
            update_interval=timedelta(
                minutes=options.get(CONF_SCAN_INTERVAL, DEFAULT_SCAN_INTERVAL)
            ),
        )

    async def disconnect(self) -> None:
        """Stop a running realtime session and disconnect from API."""
        if self._realtime_task and not self._realtime_task.done():
            self._realtime_task.cancel()
        await self._close_realtime()

    @callback
    def _start_realtime_session(self, now: datetime) -> None:
        """Start a realtime session unless one is still running."""
        if self._realtime_task and not self._realtime_task.done():
            return
        self._last_realtime = now
        self._realtime_task = self.config_entry.async_create_background_task(
            self.hass, self._realtime_session(), "gruenbeck-cloud-realtime"
        )

    @callback
    def _setup_realtime_timer(self, now: datetime) -> None:
        """Run realtime sessions on their own interval.

        The interval is independent of the status polling interval, so a
        realtime interval shorter than the status interval is honoured.
        """
        if self._realtime_interval <= timedelta(0) or self._realtime_unsub:
            return
        self._realtime_unsub = async_track_time_interval(
            self.hass,
            self._start_realtime_session,
            self._realtime_interval,
        )
        self.config_entry.async_on_unload(self._realtime_unsub)
        self._start_realtime_session(now)

    def _parameters_due(self, now: datetime) -> bool:
        """Return True if parameters should be fetched."""
        return (
            self._last_parameters is None
            or now - self._last_parameters >= self._parameter_interval
        )

    async def _realtime_session(self) -> None:
        """Fetch realtime values in a short realtime session."""
        self._realtime_data.clear()
        self._realtime_messages = 0
        listen_task: asyncio.Task[None] | None = None
        try:
            before = self.api.device.realtime if self.api.device else None
            # connect() opens the WebSocket and sends enter + refresh
            await self.api.connect()
            if self.api.device and self.api.device.realtime is not before:
                # refresh answered with realtime values via HTTP
                self.async_set_updated_data(self.api.device)
            self._realtime_ref = self.api.device.realtime if self.api.device else None
            listen_task = asyncio.create_task(
                self.api.listen(callback=self._handle_realtime_data)
            )
            try:
                await asyncio.wait_for(
                    self._realtime_data.wait(),
                    REALTIME_MAX_DURATION.total_seconds(),
                )
            except TimeoutError:
                self.logger.debug("No realtime data received")
        except (
            PyGruenbeckCloudError,
            PyGruenbeckCloudConnectionError,
            PyGruenbeckCloudConnectionClosedError,
            PyGruenbeckCloudResponseStatusError,
        ) as err:
            self.logger.warning("Realtime session failed: %s", err)
        finally:
            if listen_task:
                listen_task.cancel()
                try:
                    await listen_task
                except (asyncio.CancelledError, PyGruenbeckCloudError) as err:
                    self.logger.debug("Realtime listener stopped: %s", err)
            await self._close_realtime()

    async def _close_realtime(self) -> None:
        """Leave realtime mode and close the WebSocket session."""
        if self.api.device:
            try:
                await self.api.leave_sd()
            except PyGruenbeckCloudError as err:
                self.logger.debug("Unable to leave realtime mode: %s", err)

        # pygruenbeck_cloud reuses a closed ClientSession on reconnect,
        # so drop it to get a fresh one for the next realtime session.
        # pylint: disable=protected-access
        session = self.api._ws_session  # noqa: SLF001
        self.api._ws_session = None  # noqa: SLF001
        self.api._ws_client = None  # noqa: SLF001
        # pylint: enable=protected-access
        if session is not None and not session.closed:
            await session.close()

    @callback
    def _handle_realtime_data(self, data: Device) -> None:
        """Handle realtime data from WebSocket."""
        # The callback also fires for pings; only data messages replace
        # the realtime object.
        if data.realtime is self._realtime_ref:
            return
        self._realtime_ref = data.realtime
        self._realtime_messages += 1
        if self._realtime_messages >= REALTIME_MIN_MESSAGES:
            self._realtime_data.set()
        self.async_set_updated_data(data)

    async def service_get_device_salt_measurements(
        self, call: ServiceCall
    ) -> ServiceResponse:
        """Service to get Salt measurements."""
        device = await self.api.get_device_salt_measurements()
        if device.salt is None:
            return {"entries": []}

        return {
            "entries": [
                {
                    "date": item.date.isoformat(),
                    "value": item.value,
                }
                for item in device.salt
            ],
        }

    async def service_get_device_water_measurements(
        self, call: ServiceCall
    ) -> ServiceResponse:
        """Service to get Water measurements."""
        device = await self.api.get_device_water_measurements()
        if device.water is None:
            return {"entries": []}

        return {
            "entries": [
                {
                    "date": item.date.isoformat(),
                    "value": item.value,
                }
                for item in device.water
            ],
        }

    async def service_regenerate(self, call: ServiceCall) -> None:
        """Service to start manual regeneration."""
        await self.api.regenerate()

    async def service_change_settings(self, call: ServiceCall) -> None:
        """Service for update device settings."""
        data = {
            call.data[SERVICE_PARAM_PARAMETER]: call.data[SERVICE_PARAM_VALUE],
        }

        await self.update_device_infos_parameters(data)

    async def update_device_infos_parameters(self, data: dict[str, Any]) -> None:
        """Update Device parameters."""
        try:
            self.data = await self.api.update_device_infos_parameters(data)
        except PyGruenbeckCloudUpdateParameterError as err:
            raise HomeAssistantError(err) from err
        self._last_parameters = dt_util.utcnow()

    @callback
    def async_set_updated_data(self, data: Device) -> None:
        """Manually update data from WebSocket, avoid stopping refresh interval."""
        self.data = data
        self.last_update_success = True

        self.logger.debug(
            "Manually updated %s data",
            self.name,
        )
        self.async_update_listeners()

    async def _async_update_data(self) -> Device:
        """Update regularly data from API."""
        self.logger.debug(
            "Regularly updated %s data",
            self.name,
        )
        now = dt_util.utcnow()

        try:
            if not self.api.device:
                await self.api.set_device_from_id(self._device_id)
            device = await self.api.get_device_infos()
            if self._parameters_due(now):
                device = await self.api.get_device_infos_parameters()
                self._last_parameters = now
        except (
            Exception,
            IndexError,
            KeyError,
            PyGruenbeckCloudResponseStatusError,
        ) as err:
            raise UpdateFailed(f"Unable to get data from API: {err}") from err

        # Realtime values are optional: a failing realtime session must not
        # make the whole device unavailable.
        self._setup_realtime_timer(now)

        return device
