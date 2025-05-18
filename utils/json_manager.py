import json
import os
import logging
import asyncio
import aiofiles
from typing import Dict, Any, Optional, List
from datetime import datetime

logger = logging.getLogger(__name__)

# JSON 파일 경로 상수 설정
JSON_DIRECTORY = os.path.join(os.path.dirname(os.path.dirname(__file__)), "json_files")
CHANNELS_JSON = os.path.join(JSON_DIRECTORY, 'channels.json')

class JsonManager:
    """JSON 파일을 관리하는 클래스입니다."""
    def __init__(self):
        # 초기화 시 채널 JSON 파일 확인 및 생성
        self._ensure_json_file_exists(CHANNELS_JSON, {})
        
    def _ensure_json_file_exists(self, file_path: str, default_data: Any) -> None:
        """JSON 파일이 존재하는지 확인하고, 없으면 생성합니다."""
        try:
            if not os.path.exists(file_path):
                os.makedirs(os.path.dirname(file_path), exist_ok=True)
                with open(file_path, 'w', encoding='utf-8') as f:
                    json.dump(default_data, f, ensure_ascii=False, indent=2)
                logger.info(f"JSON file created: {file_path}")
            elif os.path.getsize(file_path) == 0:
                # 파일이 존재하지만 비어있는 경우
                with open(file_path, 'w', encoding='utf-8') as f:
                    json.dump(default_data, f, ensure_ascii=False, indent=2)
                logger.info(f"Empty JSON file initialized: {file_path}")
        except Exception as e:
            logger.error(f"Error occurred while checking/creating JSON file: {e}")

    def load_json(self, file_path: str, default_data: Any = None) -> Any:
        """JSON 파일을 로드합니다."""
        if default_data is None:
            default_data = {}
            
        try:
            if not os.path.exists(file_path):
                return default_data
            with open(file_path, 'r', encoding='utf-8') as f:
                data = json.load(f)
                logger.debug(f"JSON file loaded: {file_path}")
                return data
        except json.JSONDecodeError as e:
            logger.error(f"JSON parsing error: {file_path} - {e}")
            # 파일이 손상된 경우 기본값으로 저장
            self.save_json(file_path, default_data)
            return default_data
        except Exception as e:
            logger.error(f"Error occurred while loading JSON file: {e}")
            return default_data

    def save_json(self, file_path: str, data: Any) -> bool:
        """JSON 파일을 저장합니다."""
        try:
            os.makedirs(os.path.dirname(file_path), exist_ok=True)
            with open(file_path, 'w', encoding='utf-8') as f:
                json.dump(data, f, ensure_ascii=False, indent=2)
            logger.debug(f"JSON file saved: {file_path}")
            return True
        except Exception as e:
            logger.error(f"Error occurred while saving JSON file: {file_path} - {e}")
            return False
    
    async def async_load_json(self, file_path: str, default_data: Any = None) -> Any:
        """JSON 파일을 비동기적으로 로드합니다."""
        if default_data is None:
            default_data = {}
            
        try:
            if not os.path.exists(file_path):
                return default_data
                
            async with aiofiles.open(file_path, 'r', encoding='utf-8') as f:
                content = await f.read()
                data = json.loads(content) if content.strip() else default_data
                logger.debug(f"JSON 파일 비동기 로드됨: {file_path}")
                return data
        except json.JSONDecodeError as e:
            logger.error(f"비동기 JSON 파싱 오류: {file_path} - {e}")
            # 파일이 손상된 경우 기본값으로 저장
            await self.async_save_json(file_path, default_data)
            return default_data
        except Exception as e:
            logger.error(f"JSON 파일 비동기 로드 중 오류 발생: {e}")
            return default_data

    async def async_save_json(self, file_path: str, data: Any) -> bool:
        """JSON 파일을 비동기적으로 저장합니다."""
        try:
            os.makedirs(os.path.dirname(file_path), exist_ok=True)
            async with aiofiles.open(file_path, 'w', encoding='utf-8') as f:
                await f.write(json.dumps(data, ensure_ascii=False, indent=2))
            logger.debug(f"JSON file saved asynchronously: {file_path}")
            return True
        except Exception as e:
            logger.error(f"Error occurred while saving JSON file asynchronously: {file_path} - {e}")
            return False

# JsonManager 인스턴스 생성
json_manager = JsonManager()

# 기존 함수들을 새로운 JsonManager를 사용하도록 업데이트

def load_channels() -> Dict[str, Any]:
    """채널 설정을 로드합니다."""
    return json_manager.load_json(CHANNELS_JSON, {})

def save_channels(data: Dict[str, Any]) -> None:
    """채널 설정을 저장합니다."""
    json_manager.save_json(CHANNELS_JSON, data)

def get_channel_config(guild_id: str, channel_id: str) -> Optional[Dict[str, Any]]:
    """특정 채널의 설정을 가져옵니다."""
    data = load_channels()
    return data.get(str(guild_id), {}).get(str(channel_id))

def update_channel_config(guild_id: str, channel_id: str, config: Dict[str, Any]) -> None:
    """채널 설정을 업데이트합니다."""
    data = load_channels()
    if str(guild_id) not in data:
        data[str(guild_id)] = {}
    data[str(guild_id)][str(channel_id)] = config
    save_channels(data)
    logger.info(f"Channel configuration updated: Guild ID: {guild_id}, Channel ID: {channel_id}")

def remove_channel_config(guild_id: str, channel_id: str) -> bool:
    """채널 설정을 제거합니다. 성공 시 True 반환"""
    data = load_channels()
    guild_id = str(guild_id)
    channel_id = str(channel_id)
    
    if guild_id in data and channel_id in data[guild_id]:
        del data[guild_id][channel_id]
        if not data[guild_id]:  # 서버에 설정된 채널이 없으면 서버 항목 제거
            del data[guild_id]
        save_channels(data)
        logger.info(f"채널 설정 제거됨: 서버 ID: {guild_id}, 채널 ID: {channel_id}")
        return True
    return False

def get_all_enabled_channels() -> Dict[str, Dict[str, Dict[str, Any]]]:
    """활성화된 모든 채널 설정을 반환합니다."""
    data = load_channels()
    result = {
        guild_id: {
            channel_id: config 
            for channel_id, config in channels.items() 
            if config.get('enabled', False)
        }
        for guild_id, channels in data.items()
        if any(config.get('enabled', False) for config in channels.values())
    }
    logger.debug(f"활성화된 채널 수: {sum(len(channels) for channels in result.values())}")
    return result

async def async_load_channels() -> Dict[str, Any]:
    """채널 설정을 비동기적으로 로드합니다."""
    return await json_manager.async_load_json(CHANNELS_JSON, {})

async def async_save_channels(data: Dict[str, Any]) -> None:
    """채널 설정을 비동기적으로 저장합니다."""
    await json_manager.async_save_json(CHANNELS_JSON, data)

async def async_update_channel_config(guild_id: str, channel_id: str, config: Dict[str, Any]) -> None:
    """채널 설정을 비동기적으로 업데이트합니다."""
    data = await async_load_channels()
    if str(guild_id) not in data:
        data[str(guild_id)] = {}
    data[str(guild_id)][str(channel_id)] = config
    await async_save_channels(data)
    logger.debug(f"Channel configuration updated asynchronously: Guild ID: {guild_id}, Channel ID: {channel_id}")

async def async_remove_channel_config(guild_id: str, channel_id: str) -> bool:
    """채널 설정을 비동기적으로 제거합니다. 성공 시 True 반환"""
    data = await async_load_channels()
    guild_id = str(guild_id)
    channel_id = str(channel_id)
    
    if guild_id in data and channel_id in data[guild_id]:
        del data[guild_id][channel_id]
        if not data[guild_id]:  # 서버에 설정된 채널이 없으면 서버 항목 제거
            del data[guild_id]
        await async_save_channels(data)
        logger.info(f"채널 설정 비동기 제거됨: 서버 ID: {guild_id}, 채널 ID: {channel_id}")
        return True
    return False
