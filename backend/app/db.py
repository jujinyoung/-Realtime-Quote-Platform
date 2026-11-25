import aiomysql

from app.config import Settings


async def create_pool(settings: Settings, autocommit: bool = True) -> aiomysql.Pool:
    return await aiomysql.create_pool(
        host=settings.mysql_host,
        port=settings.mysql_port,
        user=settings.mysql_user,
        password=settings.mysql_password,
        db=settings.mysql_database,
        # 0이면 시작할 때 연결하지 않는다. DB가 잠시 내려가 있어도 프로세스는 뜨고 /health가 DOWN을 보고한다
        minsize=0,
        maxsize=5,
        autocommit=autocommit,
        connect_timeout=settings.mysql_timeout_s,
        charset="utf8mb4",
        # 세션 시간대를 UTC로 고정한다. 분봉 기준 시각은 UTC로 저장한다(HANDOFF §5)
        init_command="SET time_zone = '+00:00'",
    )
