import asyncio
import aiohttp
import logging
from cbpi.api import *
from cbpi.api.step import CBPiStep, StepResult
from cbpi.api.timer import Timer
from cbpi.api.dataclasses import NotificationType

logger = logging.getLogger(__name__)

# Глобальный словарь для хранения задач безопасности (по одному на котёл)
_safety_tasks = {}

def _make_cleanup(kettle_id, task):
    def cleanup(_):
        if _safety_tasks.get(kettle_id) is task:
            _safety_tasks.pop(kettle_id, None)
            logger.warning(f"HeatStep: Safety task for kettle {kettle_id} removed from registry")
    return cleanup

@parameters([
    Property.Kettle(label="Kettle", description="Kettle to control"),
    Property.Number(label="Target Temp", description="Target temperature (°C)", configurable=True),
    Property.Number(label="Safety Timeout", description="Auto shutoff after N minutes (default 90, 0 = disabled)", configurable=True)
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
        self._my_safety_task = None
        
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
            
            await self.setAutoMode(True)
            self.cbpi.notify(self.name, f'Heating to {self.target_temp}°C', NotificationType.SUCCESS)
            self.summary = f"Heating to {self.target_temp}°C..."
            
            if self.safety_timeout_minutes > 0:
                old_task = _safety_tasks.get(self.kettle_id)
                if old_task:
                    old_task.cancel()
                    logger.warning(f"HeatStep: previous safety task for kettle {self.kettle_id} cancelled by new start")

                task = asyncio.create_task(self._safety_shutdown(self.safety_timeout_minutes * 60))
                task.add_done_callback(_make_cleanup(self.kettle_id, task))
                _safety_tasks[self.kettle_id] = task
                self._my_safety_task = task
                
                logger.warning(f"SAFETY TIMER: Started for {self.safety_timeout_minutes} minutes on kettle {self.kettle_id}")
            else:
                logger.warning("SAFETY TIMER: disabled (timeout = 0)")
        else:
            self.cbpi.notify(self.name, 'Error: No kettle selected!', NotificationType.ERROR)
            self.summary = "Error: No kettle selected"
            
        await self.push_update()

    async def _force_off(self, kettle_id):
        """Остановить логику котла, выключить нагреватель и обновить панель. Каждый уровень в своём try."""
        kettle = self.get_kettle(kettle_id)
        if not kettle:
            logger.error(f"HeatStep: Kettle {kettle_id} NOT FOUND for force off")
            return

        try:
            await self.cbpi.kettle.stop(kettle.id)
            logger.warning(f"HeatStep: Kettle logic stopped for {kettle_id}")
        except Exception as e:
            logger.error(f"HeatStep: Failed to stop kettle logic {kettle_id}: {e}", exc_info=True)

        try:
            if kettle.heater:
                await self.actor_off(kettle.heater)
                logger.warning(f"HeatStep: Heater actor '{kettle.heater}' forced OFF directly")
        except Exception as e:
            logger.error(f"HeatStep: Failed to switch off heater {kettle.heater}: {e}", exc_info=True)

        try:
            await self.cbpi.kettle.push_udpate()
        except Exception as e:
            logger.error(f"HeatStep: Failed to push kettle update: {e}", exc_info=True)

    async def _safety_shutdown(self, seconds: int):
        """Задача безопасности: каждый уровень защиты в своём try"""
        try:
            await asyncio.sleep(seconds)
            logger.warning(f"SAFETY TIMER: timeout reached for kettle {self.kettle_id}")
            await self._force_off(self.kettle_id)
            self.cbpi.notify('SAFETY SYSTEM', f'TIMEOUT REACHED: Kettle {self.kettle_id} FORCED STOP!', NotificationType.WARNING)
            logger.warning(f"SAFETY TIMER: Execution complete. Kettle {self.kettle_id} should be OFF.")
                
        except asyncio.CancelledError:
            logger.warning(f"SAFETY TIMER: Task for kettle {self.kettle_id} was cancelled")
        except Exception as e:
            logger.error(f"SAFETY TIMER: Critical error for kettle {self.kettle_id}: {e}", exc_info=True)

    async def on_stop(self):
        await self.timer.stop()
        self.summary = ""
        
        # Отменяем ТОЛЬКО собственную safety-задачу и только при ручной остановке
        my_task = getattr(self, "_my_safety_task", None)
        if my_task is not None and not self.step_completed_normally:
            my_task.cancel()
            logger.warning("HeatStep: own safety task cancelled due to MANUAL stop")

        # Выключаем AutoMode ТОЛЬКО при ручной остановке
        if self.kettle is not None and not self.step_completed_normally:
            await self.setAutoMode(False)
            logger.warning("HeatStep: AutoMode forced OFF (manual stop)")
        elif self.step_completed_normally:
            logger.warning("HeatStep: Step finished normally. AutoMode and Safety Timer left ON.")
            
        await self.push_update()

    async def reset(self):
        self.timer = Timer(1, on_update=self.on_timer_update, on_done=self.on_timer_done)
        self.step_completed_normally = False
        kettle_id = getattr(self, "kettle_id", None)
        logger.warning(f"HeatStep: reset() called, kettle = {kettle_id}")
        if kettle_id:
            task = _safety_tasks.get(kettle_id)
            if task:
                task.cancel()
                logger.warning(f"HeatStep: safety task for kettle {kettle_id} cancelled by reset")
            # Защиту сняли - значит нагрев нельзя оставлять включённым
            await self._force_off(kettle_id)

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
