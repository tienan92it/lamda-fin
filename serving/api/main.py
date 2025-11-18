"""
FastAPI main application.
Serves trading data through REST APIs.
"""

from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse
from fastapi.middleware.cors import CORSMiddleware
from datetime import datetime
from common.logger import setup_logger
from common.config import settings
from serving.api.routers import price_router, indicators_router, features_router, trades_router
from serving.api.models.response_models import HealthResponse

logger = setup_logger(__name__)

# Create FastAPI application
app = FastAPI(
    title="Lambda Trading Data Platform API",
    description="REST API for accessing trading data from Lambda architecture",
    version="1.0.0",
    docs_url="/docs",
    redoc_url="/redoc"
)

# Add CORS middleware
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],  # Configure appropriately for production
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)


# Include routers
app.include_router(price_router.router, prefix="/api/v1")
app.include_router(indicators_router.router, prefix="/api/v1")
app.include_router(features_router.router, prefix="/api/v1")
app.include_router(trades_router.router, prefix="/api/v1")


@app.get("/", tags=["root"])
async def root():
    """Root endpoint with API information."""
    return {
        "name": "Lambda Trading Data Platform API",
        "version": "1.0.0",
        "environment": settings.environment,
        "endpoints": {
            "docs": "/docs",
            "health": "/health",
            "prices": "/api/v1/prices",
            "indicators": "/api/v1/indicators",
            "features": "/api/v1/features",
            "trades": "/api/v1/trades",
            "orderflow": "/api/v1/trades/{ticker}/orderflow",
            "orderbook": "/api/v1/trades/{ticker}/orderbook"
        }
    }


@app.get("/health", response_model=HealthResponse, tags=["health"])
async def health_check():
    """Health check endpoint."""
    try:
        # Test database connection
        from common.utils.db_utils import db_manager
        db_manager.execute_query("SELECT 1;")
        db_status = "healthy"
    except Exception as e:
        logger.error(f"Database health check failed", extra={'error': str(e)})
        db_status = "unhealthy"
    
    # TODO: Add Kafka and MinIO health checks
    
    return HealthResponse(
        status="healthy" if db_status == "healthy" else "degraded",
        timestamp=datetime.now(),
        version="1.0.0",
        services={
            "database": db_status,
            "kafka": "unknown",
            "minio": "unknown"
        }
    )


@app.exception_handler(Exception)
async def global_exception_handler(request: Request, exc: Exception):
    """Global exception handler."""
    logger.error(f"Unhandled exception", extra={
        'path': request.url.path,
        'method': request.method,
        'error': str(exc)
    })
    
    return JSONResponse(
        status_code=500,
        content={
            "error": "Internal server error",
            "detail": str(exc) if settings.environment == "development" else None,
            "timestamp": datetime.now().isoformat()
        }
    )


@app.on_event("startup")
async def startup_event():
    """Run on application startup."""
    logger.info("FastAPI application starting", extra={
        'environment': settings.environment,
        'log_level': settings.log_level
    })


@app.on_event("shutdown")
async def shutdown_event():
    """Run on application shutdown."""
    logger.info("FastAPI application shutting down")


if __name__ == "__main__":
    import uvicorn
    uvicorn.run(
        "main:app",
        host="0.0.0.0",
        port=8000,
        reload=True,
        log_level=settings.log_level.lower()
    )

