import logging
import os
import signal

from celery import shared_task
from celery.signals import worker_shutting_down

from bots.bot_controller import BotController

logger = logging.getLogger(__name__)


@shared_task(bind=True, soft_time_limit=3600)
def run_bot(self, bot_id):
    logger.info(f"Running bot {bot_id}")
    bot_controller = BotController(bot_id)
    # AKAL 20-dic: a redelivered task for a bot that already finished would sit in the main loop for an hour,
    # holding one of the worker's slots (this is how the queue got clogged). Nothing to do for such a bot.
    try:
        from bots.models import BotStates

        if bot_controller.bot_in_db.state in BotStates.post_meeting_states():
            logger.info(f"AKAL bot {bot_id} is already in post-meeting state {bot_controller.bot_in_db.state}: not running it again")
            return
    except Exception:
        logger.exception("AKAL could not check the bot state before running it")
    try:
        bot_controller.run()
    finally:
        akal_fail_bot_if_it_ended_without_a_final_event(bot_controller)


def akal_fail_bot_if_it_ended_without_a_final_event(bot_controller):
    # AKAL 20-dic: a bot task must never end leaving the bot in STAGED/JOINING/WAITING_ROOM with no final event
    # (seen in production: bots stuck in "joining" forever). If that happens, record a FATAL_ERROR so the API
    # and the webhooks say the truth and the caller can launch a replacement.
    try:
        from bots.models import BotEventManager, BotEventSubTypes, BotEventTypes, BotStates

        if getattr(bot_controller, "akal_relaunch_scheduled", False):
            return
        bot = bot_controller.bot_in_db
        bot.refresh_from_db()
        if bot.state not in (BotStates.JOINING, BotStates.WAITING_ROOM):
            return
        logger.error(f"AKAL bot {bot.object_id} task ended while the bot was still in state {bot.state}: recording FATAL_ERROR")
        BotEventManager.create_event(
            bot=bot,
            event_type=BotEventTypes.FATAL_ERROR,
            event_sub_type=BotEventSubTypes.FATAL_ERROR_PROCESS_TERMINATED,
            event_metadata={"akal_task_ended_without_final_event": True},
        )
        try:
            bot_controller.cleanup()
        except Exception:
            logger.exception("AKAL cleanup after task ended without final event failed")
    except Exception:
        logger.exception("AKAL could not record the final event for a bot task that ended early")


def kill_child_processes():
    # Get the process group ID (PGID) of the current process
    pgid = os.getpgid(os.getpid())

    try:
        # Send SIGTERM to all processes in the process group
        os.killpg(pgid, signal.SIGTERM)
    except ProcessLookupError:
        pass  # Process group may no longer exist


@worker_shutting_down.connect
def shutting_down_handler(sig, how, exitcode, **kwargs):
    # Just adding this code so we can see how to shut down all the tasks
    # when the main process is terminated.
    # It's likely overkill.
    logger.info("Celery worker shutting down, sending SIGTERM to all child processes")
    kill_child_processes()
