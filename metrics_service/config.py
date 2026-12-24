from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    DATABASE_URL: str = (
        "postgresql+asyncpg://postgres:postgres@localhost:5435/warehouse"
    )
    CACHE_TTL_SECONDS: int = 60
    SOURCE_DATABASE_URL: str = "postgresql://postgres:postgres@localhost:5434/shop"

    model_config = SettingsConfigDict(env_file=".env", extra="ignore")


settings = Settings()
