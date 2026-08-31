from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager

from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker, create_async_engine
from sqlalchemy.orm import DeclarativeBase

from app.config.settings import settings


class Base(DeclarativeBase):
    pass


from app.database import models as models  # noqa: E402,F401


engine = create_async_engine(
    settings.database_url,
    pool_pre_ping=True,
)
async_session = async_sessionmaker(
    engine,
    expire_on_commit=False,
    autoflush=False,
)
session_maker = async_session


class Database:
    def __init__(
        self,
        engine: AsyncEngine,
        session_maker: async_sessionmaker[AsyncSession],
    ) -> None:
        self._engine = engine
        self._session_maker = session_maker

    @asynccontextmanager
    async def session(self) -> AsyncGenerator["DatabaseManager", None]:
        async with self._session_maker() as session:
            db = DatabaseManager(session, self._session_maker)
            try:
                yield db
            except Exception:
                await db.rollback()
                raise

    async def close(self) -> None:
        await self._engine.dispose()


class DatabaseManager:
    def __init__(
        self,
        session: AsyncSession,
        session_maker: async_sessionmaker[AsyncSession],
    ) -> None:
        self.session = session
        self.session_maker = session_maker
        from app.database.repository import EventPaymentActivityRepository

        self.event_payment_activity = EventPaymentActivityRepository(session)

    @asynccontextmanager
    async def transaction(self) -> AsyncGenerator["DatabaseManager", None]:
        async with self.session_maker() as new_session:
            db = DatabaseManager(new_session, self.session_maker)
            try:
                yield db
                await db.commit()
            except Exception:
                await db.rollback()
                raise

    async def commit(self) -> None:
        await self.session.commit()

    async def rollback(self) -> None:
        await self.session.rollback()

database = Database(engine, session_maker)


async def get_db_session() -> AsyncGenerator[AsyncSession, None]:
    async with database.session() as db:
        yield db.session


async def init_db() -> None:
    async with engine.begin() as connection:
        await connection.run_sync(lambda _: None)


async def close_db() -> None:
    await database.close()
