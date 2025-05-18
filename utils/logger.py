import sys
import subprocess
import os

import logging
import logging.handlers
from datetime import datetime, timedelta

try:
    from rich.logging import RichHandler
    from rich.console import Console
except ImportError:
    subprocess.check_call([sys.executable,'-m', 'pip', 'install', '--upgrade', 'rich'])
    from rich.logging import RichHandler
    from rich.console import Console

try:
    from apscheduler.schedulers.background import BackgroundScheduler
except ImportError:
    subprocess.check_call([sys.executable,'-m', 'pip', 'install', '--upgrade', 'apscheduler'])
    from apscheduler.schedulers.background import BackgroundScheduler

RICH_FORMAT = "[%(filename)s:%(lineno)s] >> %(message)s"
FILE_HANDLER_FORMAT = "[%(asctime)s] [%(levelname)-8s] [%(filename)s:%(funcName)s:%(lineno)s] >> %(message)s"

# 로그 파일 저장 경로
LOG_PATH = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "logs")

def setup_logging() -> logging.Logger:
    """
    향상된 로깅 시스템을 설정합니다.
    Rich 라이브러리를 사용하여 콘솔에 색상 지원 및 향상된 가독성을 제공합니다.
    또한 파일 기반 로깅을 설정하여 로그를 파일에도 저장합니다.
    """
    # 콘솔 설정 - stderr 대신 stdout 사용 및 자동 줄바꿈 비활성화
    console = Console(stderr=False, file=sys.stdout, soft_wrap=False)

    # 기본 로깅 설정
    logging.basicConfig(
        level=logging.INFO,
        format=RICH_FORMAT,
        handlers=[RichHandler(console=console, rich_tracebacks=True, tracebacks_show_locals=True)]
    )
    logger = logging.getLogger()

    # 파일 핸들러 추가 (일별 로그 파일)
    log_filename = os.path.join(LOG_PATH, f"{datetime.now().strftime('%Y%m%d')}_log.txt")
    file_handler_exists = any(isinstance(h, logging.FileHandler) and h.baseFilename == log_filename for h in logger.handlers)

    if not file_handler_exists:
        os.makedirs(LOG_PATH, exist_ok=True)
        file_handler = logging.FileHandler(log_filename, mode="a", encoding="utf-8")
        file_handler.setLevel(logging.DEBUG)
        file_handler.setFormatter(logging.Formatter(FILE_HANDLER_FORMAT, datefmt="%Y-%m-%d %H:%M:%S"))
        logger.addHandler(file_handler)
        logger.info(f"File handler added for {log_filename}")
    else:
        logger.debug("File handler already exists.")

    # 오래된 로그 파일을 정리하는 스케줄러 시작
    start_scheduler()
    return logger

def remove_old_log_files(directory):
    """
    7일이 지난 오래된 로그 파일을 제거합니다.
    """
    today = datetime.today()

    for filename in os.listdir(directory):
        if filename.endswith("_log.txt"):
            try:
                file_date_string = filename.split("_")[0]
                file_date = datetime.strptime(file_date_string, "%Y%m%d")
                if today - file_date > timedelta(days=7):
                    file_path = os.path.join(directory, filename)
                    os.remove(file_path)
                    logging.getLogger().info(f"Old log file removed: {filename}")
            except (ValueError, IndexError) as e:
                logging.getLogger().warning(f"Failed to parse log file name: {filename} - {str(e)}")

def start_scheduler():
    """
    오래된 로그 파일을 제거하는 스케줄러를 시작합니다.
    3일마다 자정에 실행됩니다.
    """
    scheduler = BackgroundScheduler(timezone="Asia/Seoul")
    scheduler.add_job(remove_old_log_files, 'interval', days=3, args=[LOG_PATH])
    scheduler.start()
    logging.getLogger().info("Log cleanup scheduler has started.")

def handle_exception(exc_type, exc_value, exc_traceback):
    """
    처리되지 않은 예외를 로깅하기 위한 전역 예외 핸들러입니다.
    """
    logger = logging.getLogger()
    logger.error("Unhandled exception occurred", exc_info=(exc_type, exc_value, exc_traceback))

# 글로벌 예외 핸들러 설정
sys.excepthook = handle_exception
