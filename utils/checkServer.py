import discord
import os
from dotenv import load_dotenv

intents = discord.Intents.default()
intents.guilds = True  # 서버 관련 이벤트를 받기 위해 필요
intents.messages = True  # 메시지 관련 이벤트를 받기 위해 필요

# Load environment variables
load_dotenv()
TOKEN = os.getenv('DISCORD_TOKEN')

class chatbot(discord.Client):
    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)

    async def on_ready(self):
        game = discord.Game("내용")
        await self.change_presence(status=discord.Status.online, activity=game)
        print("READY")

        # 봇이 들어간 서버의 수는 self.guilds에 list 형태로 저장되어 있음.
        guild_list = self.guilds

        # 간단하게 하자면 아래와 같이 표현 가능
        print(guild_list)

        """
        하지만, 많은 서버에 들어가 있어 줄 바꿈이 필요한 경우에는 for를 이용해서 구성해야함.
        list 안에는 discord.guild.Guild 타입의 변수가 있음.
        이를 통해 정보를 불러올 수 있음. 이번 테스트에선 봇이 들어간 서버의 이름과 서버의 id를 표시하는 코드
        
        갖고 올 수 있는 서버의 정보는 아래를 참조
        URL: https://discordpy.readthedocs.io/en/latest/api.html#guild
        """
        for i in guild_list:
            print("서버 ID: {} / 서버 이름: {}".format(i.id, i.name))

    async def on_message(self, message):
        if message.author.bot:
            return

if __name__ == "__main__":
    client = chatbot(intents=intents)
    client.run(TOKEN)