import asyncio
import os
import sys
from datetime import datetime, timedelta, timezone
from typing import Dict, Any, Optional

import discord
from discord.ext import commands, tasks
from discord import app_commands
from dotenv import load_dotenv

# 로깅 시스템 설정
from utils.logger import setup_logging
import logging

# 향상된 로깅 시스템 설정
logger = setup_logging()

# 로컬 모듈 임포트
from utils.json_manager import (
    get_channel_config, update_channel_config, 
    remove_channel_config, get_all_enabled_channels,
    async_update_channel_config, async_remove_channel_config
)

intents = discord.Intents.default()
intents.messages = True
intents.guilds = True

# Load environment variables
load_dotenv()
TOKEN = os.getenv('DISCORD_TOKEN')

# 서울 타임존 설정
KST = timezone(timedelta(hours=9))

class MessageCleanerBot(commands.Bot):
    def __init__(self, **kwargs):
        super().__init__(**kwargs)
        self.synced = False
        self.cleanup_tasks: Dict[int, tasks.Loop] = {}
        self.last_message_times: Dict[int, datetime] = {}
        self.intervals: Dict[int, int] = {}
        self.loaded = False

    async def setup_hook(self):
        """봇 시작 시 설정을 로드하고 명령어를 동기화합니다."""
        try:
            await self.tree.sync()
            # 초기 로드 상태를 True로 설정하여 메시지 처리는 가능하게 함
            self.loaded = True
            self.synced = True  # 명령어 동기화 완료 표시
            # 채널 설정 로드는 on_ready 이벤트에서 수행
            logger.info("Command sync completed, channels will be loaded when the bot is ready")
        except Exception as e:
            logger.error(f"Error occurred while syncing commands: {e}")
            self.loaded = False

    async def load_persistent_data(self):
        """저장된 채널 설정을 로드하고 태스크를 시작합니다."""
        try:
            logger.info("Loading saved channel configurations...")
            enabled_channels = get_all_enabled_channels()  # 동기적 로드는 초기화에 적합합니다
            logger.info(f"Found {sum(len(channels) for channels in enabled_channels.values())} enabled channels in configuration")
            
            for guild_id, channels in enabled_channels.items():
                logger.debug(f"Processing guild ID: {guild_id} with {len(channels)} channels")
                for channel_id, config in channels.items():
                    try:
                        channel = self.get_channel(int(channel_id))
                        if not channel:
                            logger.warning(f"Channel ID {channel_id} not found, skipping")
                            continue
                            
                        if not config.get('enabled', False):
                            logger.debug(f"Channel {channel.name} (ID: {channel_id}) is disabled, skipping")
                            continue
                            
                        # 이전에 저장된 마지막 활동 시간 로드
                        last_act = config.get('last_activity')
                        if last_act and last_act != "null":
                            try:
                                dt = datetime.fromisoformat(last_act)
                                self.last_message_times[channel.id] = dt
                                logger.debug(f"Loaded last activity time for channel {channel.name}: {dt.isoformat()}")
                            except Exception as e:
                                logger.error(f"Invalid last_activity format for channel {channel_id}: {e}")
                        else:
                            # 마지막 활동 시간이 없으면 현재 시간으로 설정
                            self.last_message_times[channel.id] = datetime.now(KST)
                            logger.debug(f"No saved last activity time for channel {channel.name}, using current time")
                            
                        interval = config.get('interval', 60)  # 기본값 60분
                        await self._start_cleanup_task(channel, interval)
                        logger.info(f"Channel loaded: {channel.name} (ID: {channel_id}), interval: {interval} min")
                    except Exception as e:
                        logger.error(f"Failed to load channel {channel_id} settings: {e}")
        except Exception as e:
            logger.error(f"Error occurred while loading saved settings: {e}")

    async def _start_cleanup_task(self, channel: discord.TextChannel, interval: int):
        """청소 태스크를 시작합니다."""
        if channel.id in self.cleanup_tasks:
            self.cleanup_tasks[channel.id].cancel()
            del self.cleanup_tasks[channel.id]

        # interval 저장
        self.intervals[channel.id] = interval

        # 초기 last_activity 없으면 현재 시간 설정
        if not self.last_message_times.get(channel.id):
            self.last_message_times[channel.id] = datetime.now(KST)

        # 스케줄 예약
        loop = asyncio.get_running_loop()
        task = loop.create_task(self._cleanup_after_delay(channel))
        self.cleanup_tasks[channel.id] = task

        # 설정 저장
        await self._save_channel_config(channel, interval, True)

    async def _cleanup_after_delay(self, channel: discord.TextChannel):
        """last_activity에 설정된 시간 이후에 청소를 수행합니다."""
        interval = self.intervals.get(channel.id)
        last = self.last_message_times.get(channel.id)
        if interval is None or last is None:
            return

        now = datetime.now(KST)
        elapsed = (now - last).total_seconds()
        remaining = interval * 60 - elapsed
        if remaining > 0:
            await asyncio.sleep(remaining)

        # 예약이 취소되지 않았는지 확인
        if self.cleanup_tasks.get(channel.id) is None:
            return

        await self._delete_messages_with_rate_limit(channel)
        logger.info(f"Scheduled cleanup completed in channel {channel.name}")

        # 상태 초기화
        self.last_message_times[channel.id] = None
        config = get_channel_config(str(channel.guild.id), str(channel.id))
        if config:
            config['last_activity'] = None
            await async_update_channel_config(str(channel.guild.id), str(channel.id), config)

        # 예약 작업 제거
        del self.cleanup_tasks[channel.id]
        del self.intervals[channel.id]

    async def _check_and_clean_channel(self, channel: discord.TextChannel, interval: int):
        """채널을 확인하고 필요한 경우 청소를 수행합니다."""
        try:
            now = datetime.now(KST)
            last_message_time = self.last_message_times.get(channel.id)
            
            # last_message_time이 없으면 청소를 수행하지 않음
            if not last_message_time:
                logger.debug(f"No last message time for channel {channel.name} (ID: {channel.id}), skipping cleanup check")
                return
                
            # 정확한 시간 계산 (밀리초 단위까지 고려)
            time_diff = now - last_message_time
            time_diff_minutes = time_diff.total_seconds() / 60
            cleanup_time = interval
            
            logger.debug(f"Channel {channel.name} (ID: {channel.id}): Last activity at {last_message_time.strftime('%H:%M:%S.%f')}, current time: {now.strftime('%H:%M:%S.%f')}, time diff: {time_diff_minutes:.3f} min, cleanup interval: {interval} min")
            
            # 정확한 시간 비교 (소수점 3자리까지 비교하여 정밀도 향상)
            if time_diff_minutes >= cleanup_time:
                logger.info(f"Time to clean channel {channel.name} - elapsed time: {time_diff_minutes:.3f} min")
                await self._delete_messages_with_rate_limit(channel)
                logger.info(f"Cleanup completed in channel {channel.name}")
                # 청소 후 마지막 활동 시간을 None으로 설정 (다음 메시지가 올 때까지 청소하지 않음)
                self.last_message_times[channel.id] = None
                
                # JSON 파일에도 last_activity를 null로 저장
                config = get_channel_config(str(channel.guild.id), str(channel.id))
                if config:
                    config['last_activity'] = None
                    await async_update_channel_config(str(channel.guild.id), str(channel.id), config)
        except Exception as e:
            logger.error(f"Error occurred while cleaning channel {channel.id}: {e}")

    async def _delete_messages_with_rate_limit(self, channel: discord.TextChannel):
        """속도 제한을 준수하며 메시지를 삭제합니다."""
        try:
            deleted = await channel.purge(limit=100)
            if deleted:
                logger.info(f"Deleted {len(deleted)} messages in channel {channel.name}")
                await asyncio.sleep(1)  # Rate limit 방지
        except Exception as e:
            logger.error(f"메시지 삭제 중 오류: {e}")

    async def _save_channel_config(self, channel: discord.TextChannel, interval: int, enabled: bool):
        """채널 설정을 저장합니다."""
        if not hasattr(channel, 'guild') or not channel.guild:
            return
            
        config = {
            'option': 'periodic',
            'interval': interval,
            'last_activity': None,
            'enabled': enabled
        }
        await async_update_channel_config(str(channel.guild.id), str(channel.id), config)

    def update_last_activity(self, channel_id: int):
        """채널의 마지막 활동 시간을 업데이트합니다."""
        now = datetime.now(KST)
        self.last_message_times[channel_id] = now

        # 예약 재설정
        task = self.cleanup_tasks.get(channel_id)
        if task:
            task.cancel()

        interval = self.intervals.get(channel_id)
        channel = self.get_channel(channel_id)
        if interval and channel:
            loop = asyncio.get_running_loop()
            new_task = loop.create_task(self._cleanup_after_delay(channel))
            self.cleanup_tasks[channel_id] = new_task

bot = MessageCleanerBot(command_prefix='!', intents=intents)

@bot.event
async def on_ready():
    logger.info(f'Bot logged in: {bot.user} (ID: {bot.user.id})')
    logger.info(f'Number of connected servers: {len(bot.guilds)}')
    
    # 봇이 완전히 준비되었을 때 채널 설정 로드
    await bot.load_persistent_data()
    
    if not bot.synced:
        try:
            synced = await bot.tree.sync()
            logger.debug(f'Number of synced commands: {len(synced)}')
            bot.synced = True
        except Exception as e:
            logger.error(f'Failed to sync commands: {e}')

@bot.event
async def on_message(message):
    if message.author.bot or not bot.loaded:
        return
        
    try:
        # 설정이 있는 채널인지 확인
        if hasattr(message.channel, 'guild') and message.channel.guild:
            config = get_channel_config(str(message.channel.guild.id), str(message.channel.id))
            if config and config.get('enabled', False):
                # 마지막 활동 시간 업데이트 및 저장
                bot.update_last_activity(message.channel.id)
                # 마지막 활동 시간을 JSON 파일에도 저장
                config['last_activity'] = datetime.now(KST).isoformat()
                await async_update_channel_config(
                    str(message.channel.guild.id), 
                    str(message.channel.id),
                    config
                )
    except Exception as e:
        logger.error(f'Error occurred while processing message: {e}')
    
    await bot.process_commands(message)

# 유틸리티 함수들

def create_embed(title: str, description: str = None, color: discord.Color = None) -> discord.Embed:
    """임베드 메시지를 생성합니다."""
    if color is None:
        color = discord.Color.blue()
    embed = discord.Embed(title=title, color=color)
    if description:
        embed.description = description
    return embed

async def check_user_permissions(interaction: discord.Interaction) -> bool:
    """
    사용자가 명령어를 실행할 권한이 있는지 확인합니다.
    
    Args:
        interaction: 디스코드 인터랙션 객체
        
    Returns:
        bool: 권한이 있으면 True, 없으면 False
    """
    if not interaction.guild:
        return False
        
    # 서버 관리자 또는 메시지 관리 권한이 있는지 확인
    if interaction.user.guild_permissions.administrator or interaction.user.guild_permissions.manage_messages:
        return True
        
    # 특정 역할 확인 (예: '관리자' 역할이 있는지)
    required_roles = ["관리자", "봇 관리자", "봇관리자", "풀봇"]
    user_roles = [role.name.lower() for role in interaction.user.roles]
    
    if any(role.lower() in user_roles for role in required_roles):
        return True
        
    # 권한이 없는 경우
    await interaction.response.send_message(embed=create_embed(
        "❌ 권한 없음",
        "이 명령어를 실행할 권한이 없습니다.\n\n"
        "필요한 권한: '관리자' or '봇 관리자' or '봇관리자' or '풀봇' 역할",
        discord.Color.red()
    ), ephemeral=True)
    return False
    
# 커맨드 정의
@bot.tree.command(name="풀봇", description="채널의 메시지를 관리합니다.")
@app_commands.describe(
    채널="대상 채널을 지정하세요.",
    옵션="삭제 옵션을 선택하세요",
    시간="시간을 지정하세요. 예: 10분, 1시간, 3시간, 1일, 끄기 (단위 미입력 시 기본 단위 '분' 적용)"
)
@app_commands.choices(
    옵션=[
        app_commands.Choice(name="주기적 삭제", value="주기적 삭제"),
        app_commands.Choice(name="즉시 삭제", value="즉시 삭제"),
        app_commands.Choice(name="상태", value="상태")
    ]
)
async def 풀봇(interaction: discord.Interaction, 채널: discord.TextChannel, 옵션: app_commands.Choice[str], 시간: str = None):
    if not await check_user_permissions(interaction):
        return

    await interaction.response.defer(ephemeral=True)
    if 옵션.value == "주기적 삭제":
        await handle_periodic_cleanup(interaction, 채널, 시간)
    elif 옵션.value == "즉시 삭제":
        await handle_immediate_cleanup(interaction, 채널, 시간)
    elif 옵션.value == "상태":
        await show_channel_status(interaction, 채널)
    else:
        await interaction.followup.send(embed=create_embed("잘못된 옵션입니다.", "올바른 옵션을 선택하세요."), ephemeral=True)

async def handle_periodic_cleanup(interaction: discord.Interaction, 채널: discord.TextChannel, 시간: str = None):
    """주기적 삭제를 설정하거나 해제합니다."""
    if not 시간 or 시간 == "끄기":
        # 주기적 삭제 비활성화
        if 채널.id in bot.cleanup_tasks:
            bot.cleanup_tasks[채널.id].cancel()
            del bot.cleanup_tasks[채널.id]
            
        # 설정에서 제거
        removed = remove_channel_config(str(interaction.guild.id), str(채널.id))
        
        if removed:
            await interaction.followup.send(embed=create_embed(
                f"{채널.name} 채널 설정",
                "✅ 주기적 삭제가 비활성화되었습니다.",
                discord.Color.green()
            ), ephemeral=True)
        else:
            await interaction.followup.send(embed=create_embed(
                f"{채널.name} 채널 설정",
                "ℹ️ 이미 주기적 삭제가 설정되어 있지 않습니다.",
                discord.Color.blue()
            ), ephemeral=True)
    else:
        # 주기적 삭제 설정
        interval = parse_time_string(시간)
        if interval is None or interval <= 0:
            await interaction.followup.send(embed=create_embed(
                "❌ 오류",
                "잘못된 시간 형식입니다.\n예: 10분, 1시간, 3시간, 1일",
                discord.Color.red()
            ), ephemeral=True)
            return

        # 태스크 시작
        await bot._start_cleanup_task(채널, interval)
        
        formatted_time = format_time_display(시간)
        await interaction.followup.send(embed=create_embed(
            f"✅ {채널.name} 채널 설정 완료",
            f"주기적 삭제가 설정되었습니다.\n\n"
            f"• 삭제 주기: {formatted_time}\n"
            f"• 마지막 활동 시간: 기록 없음\n\n"
            f"채널에 메시지가 없으면 {formatted_time} 후 자동으로 삭제됩니다.",
            discord.Color.green()
        ), ephemeral=True)

async def handle_immediate_cleanup(interaction: discord.Interaction, 채널: discord.TextChannel, 시간: str = None):
    """지정된 기간 동안의 메시지를 즉시 삭제합니다."""
    try:
        if not 시간 or 시간 == "전체":
            # 전체 메시지 삭제
            try:
                await bot._delete_messages_with_rate_limit(채널)
                await interaction.followup.send(embed=create_embed(
                    f"✅ {채널.name} 채널 청소 완료",
                    "모든 메시지가 삭제되었습니다.",
                    discord.Color.green()
                ), ephemeral=True)
            except discord.Forbidden:
                await interaction.followup.send(embed=create_embed(
                    "❌ 권한 오류",
                    "메시지를 삭제할 권한이 없습니다.",
                    discord.Color.red()
                ), ephemeral=True)
            except Exception as e:
                logger.error(f"메시지 삭제 중 오류: {e}")
                await interaction.followup.send(embed=create_embed(
                    "❌ 오류 발생",
                    f"메시지 삭제 중 오류가 발생했습니다: {str(e)}",
                    discord.Color.red()
                ), ephemeral=True)
        else:
            # 지정된 기간 동안의 메시지 삭제
            delta = parse_time_string(시간)
            if delta is None or delta <= 0:
                await interaction.followup.send(embed=create_embed(
                    "❌ 잘못된 시간 형식",
                    "올바른 시간 형식을 입력해주세요.\n예: 10분, 1시간, 3시간, 1일",
                    discord.Color.red()
                ), ephemeral=True)
                return

            cutoff = datetime.now(KST) - timedelta(minutes=delta)
            try:
                deleted = await 채널.purge(after=cutoff, limit=None)
                await interaction.followup.send(embed=create_embed(
                    f"✅ {채널.name} 채널 청소 완료",
                    f"{시간} 동안의 메시지 {len(deleted)}개가 삭제되었습니다.",
                    discord.Color.green()
                ), ephemeral=True)
            except discord.Forbidden:
                await interaction.followup.send(embed=create_embed(
                    "❌ 권한 오류",
                    "메시지를 삭제할 권한이 없습니다.",
                    discord.Color.red()
                ), ephemeral=True)
            except Exception as e:
                logger.error(f"메시지 삭제 중 오류: {e}")
                await interaction.followup.send(embed=create_embed(
                    "❌ 오류 발생",
                    f"메시지 삭제 중 오류가 발생했습니다: {str(e)}",
                    discord.Color.red()
                ), ephemeral=True)
    except Exception as e:
        logger.error(f"즉시 삭제 처리 중 오류: {e}")
        await interaction.followup.send(embed=create_embed(
            "❌ 오류 발생",
            "처리 중 오류가 발생했습니다. 나중에 다시 시도해주세요.",
            discord.Color.red()
        ), ephemeral=True)

async def show_channel_status(interaction: discord.Interaction, 채널: discord.TextChannel):
    """채널의 현재 상태를 보여줍니다."""
    try:
        # 설정 가져오기
        config = get_channel_config(str(interaction.guild.id), str(채널.id))
        
        if not config or not config.get('enabled', False):
            await interaction.followup.send(embed=create_embed(
                f"ℹ️ {채널.name} 채널 상태",
                "이 채널에는 주기적 삭제가 설정되어 있지 않습니다.",
                discord.Color.blue()
            ), ephemeral=True)
            return
            
        # 설정된 인터벌 가져오기
        interval = config.get('interval', '알 수 없음')
        if interval != '알 수 없음':
            interval_str = f"{interval}분"
            if interval >= 60:
                hours = interval // 60
                minutes = interval % 60
                interval_str = f"{hours}시간"
                if minutes > 0:
                    interval_str += f" {minutes}분"
        
        # 마지막 활동 시간 가져오기
        last_activity = config.get('last_activity')
        if last_activity:
            try:
                last_activity_dt = datetime.fromisoformat(last_activity).astimezone(KST)
                last_activity_str = last_activity_dt.strftime('%Y-%m-%d %H:%M:%S')
                 
                # 마지막 활동으로부터 경과한 시간 계산
                now = datetime.now(KST)
                time_since_last_activity = now - last_activity_dt
                 
                # 경과 시간을 읽기 쉽게 변환
                days, seconds = time_since_last_activity.days, time_since_last_activity.seconds
                hours = seconds // 3600
                minutes = (seconds % 3600) // 60
                 
                time_elapsed = []
                if days > 0:
                    time_elapsed.append(f"{days}일")
                if hours > 0:
                    time_elapsed.append(f"{hours}시간")
                if minutes > 0 or not time_elapsed:
                    time_elapsed.append(f"{minutes}분")
                 
                time_elapsed_str = " ".join(time_elapsed)
                 
            except (ValueError, TypeError):
                last_activity_str = "기록 없음"
                time_elapsed_str = "알 수 없음"
        else:
            last_activity_str = "기록 없음"
            time_elapsed_str = "알 수 없음"
         
        # 상태 메시지 생성
        description = (
            f"**• 설정된 삭제 주기**: {interval_str}\n"
            f"**• 마지막 활동 시간**: {last_activity_str}\n"
            f"**• 마지막 활동으로부터 경과**: {time_elapsed_str}\n\n"
        )
        
        # 다음 청소까지 남은 시간 계산
        if last_activity and interval != '알 수 없음' and isinstance(interval, int):
            try:
                next_cleanup = last_activity_dt + timedelta(minutes=interval)
                time_until_cleanup = next_cleanup - now
                 
                if time_until_cleanup.total_seconds() > 0:
                    days = time_until_cleanup.days
                    seconds = time_until_cleanup.seconds
                    hours = seconds // 3600
                    minutes = (seconds % 3600) // 60
                     
                    time_left = []
                    if days > 0:
                        time_left.append(f"{days}일")
                    if hours > 0:
                        time_left.append(f"{hours}시간")
                    if minutes > 0 or not time_left:
                        time_left.append(f"{minutes}분")
                     
                    description += f"**• 다음 청소까지 남은 시간**: {' '.join(time_left)}"
                else:
                    description += "**• 상태**: 곧 청소될 예정입니다."
            except Exception as e:
                logger.error(f"Error occurred while calculating next cleanup time: {e}")
         
        await interaction.followup.send(embed=create_embed(
            f"ℹ️ {채널.name} 채널 상태",
            description,
            discord.Color.blue()
        ), ephemeral=True)
        
    except Exception as e:
        logger.error(f"Error occurred while checking status: {e}")
        await interaction.followup.send(embed=create_embed(
            "❌ 오류 발생",
            "상태를 확인하는 중 오류가 발생했습니다. 나중에 다시 시도해주세요.",
            discord.Color.red()
        ), ephemeral=True)

def parse_time_string(time_str: str) -> Optional[int]:
    """
    시간 문자열을 분 단위 정수로 변환합니다.
    
    Args:
        time_str: 변환할 시간 문자열 (예: "10분", "2시간", "1일")
        
    Returns:
        int: 분 단위로 변환된 시간. 변환에 실패한 경우 None을 반환합니다.
    """
    if not time_str:
        return None
        
    try:
        time_str = time_str.strip().lower()
        
        if time_str == "끄기" or time_str == "off":
            return None
            
        if time_str == "전체" or time_str == "all":
            return 0
            
        if time_str.endswith("분"):
            return int(time_str[:-1])
            
        if time_str.endswith("시간"):
            return int(time_str[:-2]) * 60
            
        if time_str.endswith("h"):
            return int(time_str[:-1]) * 60
            
        if time_str.endswith("일"):
            return int(time_str[:-1]) * 24 * 60
            
        if time_str.endswith("d"):
            return int(time_str[:-1]) * 24 * 60
            
        # 숫자만 있는 경우 분으로 간주
        return int(time_str)
        
    except (ValueError, AttributeError) as e:
        logger.debug(f"시간 파싱 실패: {time_str}, 오류: {e}")
        return None


def format_time_display(time_str: str) -> str:
    """
    시간 문자열을 표시용으로 포맷팅합니다.
    단위가 없는 경우 '분'을 추가합니다.
    
    Args:
        time_str: 원본 시간 문자열
        
    Returns:
        str: 포맷팅된 시간 문자열
    """
    if not time_str:
        return time_str
        
    time_str_stripped = time_str.strip().lower()
    
    if time_str_stripped in ["끄기", "off", "전체", "all"]:
        return time_str
    
    if any(time_str_stripped.endswith(unit) for unit in ["분", "시간", "일", "h", "d"]):
        return time_str
    
    try:
        int(time_str_stripped)
        return f"{time_str}분"
    except ValueError:
        return time_str


# 봇 실행
bot.run(TOKEN)
