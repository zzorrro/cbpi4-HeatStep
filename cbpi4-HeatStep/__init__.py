import asyncio
import time
import aiohttp
import logging
from cbpi.api import *
from cbpi.api.step import CBPiStep, StepResult
from cbpi.api.timer import Timer
from cbpi.api.dataclasses import NotificationType

logger = logging.getLogger(__name__)

WATCH_INTERVAL = 5  # секунд между проверками сторожевого цикла

# Котлы под наблюдением: kettle_id -> {"timeout": секунды (0 = выкл), "since": время старта нагрева или None}
_watch = {}
_watchdog_task = None


async def _force_kettle_off(cbpi, kettle_id):
    """Остановить логику котла, выключить нагреватель и обновить панель. Каждый уровень в своём try."""
    kettle = cbpi.kettle.find_by_id(kettle_id)
    if not kettle:
        logger.error(f"HeatStep: Kettle {kettle_id} NOT FOUND for force off")
        return

    try:
        await cbpi.kettle.stop(kettle.id)
        logger.warning(f"HeatStep: Kettle logic stopped for {kettle_id}")
    except Exception as e:
        logger.error(f"HeatStep: Failed to stop kettle logic {kettle_id}: {e}", exc_info=True)

    try:
        if kettle.heater:
            await cbpi.actor.off(kettle.heater)
            logger.warning(f"HeatStep: Heater actor '{kettle.heater}' forced OFF directly")
    except Exception as e:
        logger.error(f"HeatStep: Failed to switch off heater {kettle.heater}: {e}", exc_info=True)

    try:
        await cbpi.kettle.push_udpate()
    except Exception as e:
        logger.error(f"HeatStep: Failed to push kettle update: {e}", exc_info=True)


async def _watchdog_loop(cbpi):
    """Следит за котлами из _watch: таймер идёт только пока логика котла включена."""
    logger.warning("SAFETY WATCHDOG: started")
    while True:
        try:
            await asyncio.sleep(WATCH_INTERVAL)
            now = time.monotonic()
            for kettle_id, info in list(_watch.items()):
                kettle = cbpi.kettle.find_by_id(kettle_id)
                running = bool(kettle and kettle.instance and kettle.instance.state)

                if not running:
                    if info["since"] is not None:
                        logger.warning(f"SAFETY WATCHDOG: kettle {kettle_id} is OFF, timer reset")
                        info["since"] = None
                    continue

                if info["since"] is None:
                    info["since"] = now
                    logger.warning(f"SAFETY WATCHDOG: heating started on kettle {kettle_id}, timeout {int(info['timeout'] // 60)} min")
                    continue

                if info["timeout"] > 0 and now - info["since"] >= info["timeout"]:
                    logger.warning(f"SAFETY WATCHDOG: timeout reached for kettle {kettle_id}")
                    info["since"] = None
                    await _force_kettle_off(cbpi, kettle_id)
                    cbpi.notify('SAFETY SYSTEM', f'TIMEOUT REACHED: Kettle {kettle_id} FORCED STOP!', NotificationType.WARNING)

        except asyncio.CancelledError:
            logger.warning("SAFETY WATCHDOG: cancelled")
            raise
        except Exception as e:
            logger.error(f"SAFETY WATCHDOG: error: {e}", exc_info=True)


def _ensure_watchdog(cbpi):
    global _watchdog_task
    if _watchdog_task is None or _watchdog_task.done():
        _watchdog_task = asyncio.create_task(_watchdog_loop(cbpi))


@parameters([
    Property.Kettle(label="Kettle", description="Kettle to control"),
    Property.Number(label="Target Temp", description="Target temperature (°C)", configurable=True),
    Property.Number(label="Safety Timeout", description="Auto shutoff after N minutes of continuous heating (default 90, 0 = disabled)", configurable=True)
])
class HeatStep(CBPiStep):

    async def on_timer_done(self, timer):
        self.summary = ""
        self.step_completed_normally = True
        await self.next()

    async def on_timer_update(self, timer, seconds):
        self.summary = Timer.format_time(seconds)
        await self.push_update()

    async def on_start(self):
        self.port = str(self.cbpi.static_config.get('port', 8000))
        self.step_completed_normally = False
        
        self.safety_timeout_minutes = int(self.props.get("Safety Timeout", 90))
        logger.warning(f"HeatStep: on_start, safety timeout = {self.safety_timeout_minutes} min")
        
        if self.timer is None:
            self.timer = Timer(1, on_update=self.on_timer_update, on_done=self.on_timer_done)
        self.timer.start()
        
        self.kettle = self.get_kettle(self.props.Kettle)
        self.target_temp = float(self.props.get("Target Temp", 80))
        self.kettle_id = self.kettle.id if self.kettle else None
        
        if self.kettle is not None:
            self.kettle.target_temp = self.target_temp

            # Регистрируем котёл в сторожевом цикле (таймер пойдёт, когда логика котла включится)
            info = _watch.get(self.kettle_id)
            if info is None:
                _watch[self.kettle_id] = {"timeout": self.safety_timeout_minutes * 60, "since": None}
            else:
                info["timeout"] = self.safety_timeout_minutes * 60
            _ensure_watchdog(self.cbpi)
            
            await self.setAutoMode(True)
            self.cbpi.notify(self.name, f'Heating to {self.target_temp}°C', NotificationType.SUCCESS)
            self.summary = f"Heating to {self.target_temp}°C..."
        else:
            self.cbpi.notify(self.name, 'Error: No kettle selected!', NotificationType.ERROR)
            self.summary = "Error: No kettle selected"
            
        await self.push_update()

    async def on_stop(self):
        await self.timer.stop()
        self.summary = ""

        # Выключаем AutoMode ТОЛЬКО при ручной остановке (сторожевой цикл сам сбросит таймер)
        if self.kettle is not None and not self.step_completed_normally:
            await self.setAutoMode(False)
            logger.warning("HeatStep: AutoMode forced OFF (manual stop)")
        elif self.step_completed_normally:
            logger.warning("HeatStep: Step finished normally. AutoMode left ON, watchdog keeps control.")
            
        await self.push_update()

    async def reset(self):
        self.timer = Timer(1, on_update=self.on_timer_update, on_done=self.on_timer_done)
        self.step_completed_normally = False
        kettle_id = getattr(self, "kettle_id", None)
        logger.warning(f"HeatStep: reset() called, kettle = {kettle_id}")
        if kettle_id:
            await _force_kettle_off(self.cbpi, kettle_id)

    async def run(self):
        while self.running == True:
            await asyncio.sleep(1)
        return StepResult.DONE

    async def setAutoMode(self, auto_state):
        try:
            if self.kettle is None:
                return
            
            if (self.kettle.instance is None or self.kettle.instance.state == False) and (auto_state is True):
                url = f"http://127.0.0.1:{self.port}/kettle/{self.kettle.id}/toggle"
                async with aiohttp.ClientSession() as session:
                    async with session.post(url) as response:
                        return await response.text()
            
            elif self.kettle.instance is not None and self.kettle.instance.state == True and (auto_state is False):
                await self.cbpi.kettle.stop(self.kettle.id)
                await self.push_update()
                
        except Exception as e:
            logging.error(f"Failed to switch KettleLogic {self.kettle.id}: {e}")


def setup(cbpi):
    cbpi.plugin.register("HeatStep", HeatStep)
    logger.info("HeatStep plugin loaded")
