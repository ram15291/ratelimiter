from django.urls import path
from ratelimit_service import (
    check_rate_limit,
    update_rules,
    get_current_rules,
    prometheus_metrics
)

urlpatterns = [
    path("check", check_rate_limit),
    path("update_rules", update_rules),
    path("rules", get_current_rules),
    path("metrics", prometheus_metrics),
]