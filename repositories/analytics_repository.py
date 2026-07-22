"""
analytics_repository.py — Queries against the star schema.

All analytics queries live here. They hit fact_tickets joined to
dimension tables — never the staging table or operational tables.

Each method returns plain dicts so they can be passed directly
back to Claude as tool responses or to a BI dashboard.
"""

import logging
from sqlalchemy.orm import Session
from sqlalchemy import func, case

from app.models.schema import FactTicket, DimUser, DimRequestType, DimDate, DimStatus

logger = logging.getLogger(__name__)


class AnalyticsRepository:

    def __init__(self, db: Session):
        self.db = db

    def get_tickets_by_month(self) -> list[dict]:
        """
        Returns ticket volume grouped by year and month.
        Answers: 'how many tickets were created each month?'

        SQL equivalent:
            SELECT d.year, d.month_name, COUNT(*) as ticket_count
            FROM fact_tickets f
            JOIN dim_date d ON f.date_key = d.date_key
            GROUP BY d.year, d.month_name, d.month
            ORDER BY d.year, d.month
        """
        results = (
            self.db.query(
                DimDate.year,
                DimDate.month_name,
                DimDate.month,
                func.count(FactTicket.ticket_key).label("ticket_count")
            )
            .join(DimDate, FactTicket.date_key == DimDate.date_key)
            .group_by(DimDate.year, DimDate.month_name, DimDate.month)
            .order_by(DimDate.year, DimDate.month)
            .all()
        )
        return [
            {
                "year":         r.year,
                "month":        r.month_name,
                "ticket_count": r.ticket_count
            }
            for r in results
        ]

    def get_tickets_by_type(self) -> list[dict]:
        """
        Returns ticket volume grouped by request type and category.
        Answers: 'what are the most common issues?'

        SQL equivalent:
            SELECT r.category, r.request_type_name, COUNT(*) as ticket_count
            FROM fact_tickets f
            JOIN dim_request_type r ON f.request_type_key = r.request_type_key
            GROUP BY r.category, r.request_type_name
            ORDER BY ticket_count DESC
        """
        results = (
            self.db.query(
                DimRequestType.category,
                DimRequestType.request_type_name,
                func.count(FactTicket.ticket_key).label("ticket_count")
            )
            .join(DimRequestType, FactTicket.request_type_key == DimRequestType.request_type_key)
            .group_by(DimRequestType.category, DimRequestType.request_type_name)
            .order_by(func.count(FactTicket.ticket_key).desc())
            .all()
        )
        return [
            {
                "category":     r.category,
                "request_type": r.request_type_name,
                "ticket_count": r.ticket_count
            }
            for r in results
        ]

    def get_resolution_stats_by_type(self) -> list[dict]:
        """
        Returns average and max resolution time per ticket type.
        Answers: 'which ticket types take longest to resolve?'
        Only includes resolved tickets (resolution_hours is not NULL).

        SQL equivalent:
            SELECT r.request_type_name,
                   AVG(f.resolution_hours) as avg_hours,
                   MAX(f.resolution_hours) as max_hours,
                   COUNT(*) as resolved_count
            FROM fact_tickets f
            JOIN dim_request_type r ON f.request_type_key = r.request_type_key
            WHERE f.resolution_hours IS NOT NULL
            GROUP BY r.request_type_name
            ORDER BY avg_hours DESC
        """
        results = (
            self.db.query(
                DimRequestType.request_type_name,
                func.avg(FactTicket.resolution_hours).label("avg_hours"),
                func.max(FactTicket.resolution_hours).label("max_hours"),
                func.count(FactTicket.ticket_key).label("resolved_count")
            )
            .join(DimRequestType, FactTicket.request_type_key == DimRequestType.request_type_key)
            .filter(FactTicket.resolution_hours.isnot(None))
            .group_by(DimRequestType.request_type_name)
            .order_by(func.avg(FactTicket.resolution_hours).desc())
            .all()
        )
        return [
            {
                "request_type":  r.request_type_name,
                "avg_hours":     round(float(r.avg_hours), 1) if r.avg_hours else None,
                "max_hours":     r.max_hours,
                "resolved_count": r.resolved_count
            }
            for r in results
        ]

    def get_tickets_by_department(self) -> list[dict]:
        """
        Returns ticket volume grouped by user department.
        Answers: 'which department raises the most tickets?'

        SQL equivalent:
            SELECT u.department, COUNT(*) as ticket_count
            FROM fact_tickets f
            JOIN dim_user u ON f.user_key = u.user_key
            GROUP BY u.department
            ORDER BY ticket_count DESC
        """
        results = (
            self.db.query(
                DimUser.department,
                func.count(FactTicket.ticket_key).label("ticket_count")
            )
            .join(DimUser, FactTicket.user_key == DimUser.user_key)
            .group_by(DimUser.department)
            .order_by(func.count(FactTicket.ticket_key).desc())
            .all()
        )
        return [
            {
                "department":   r.department,
                "ticket_count": r.ticket_count
            }
            for r in results
        ]

    def get_open_vs_resolved(self) -> dict:
        """
        Returns a high-level breakdown of open vs resolved tickets.
        Answers: 'what is our current backlog?'

        SQL equivalent:
            SELECT
                SUM(CASE WHEN s.is_resolved = false THEN 1 ELSE 0 END) as open_count,
                SUM(CASE WHEN s.is_resolved = true  THEN 1 ELSE 0 END) as resolved_count,
                COUNT(*) as total
            FROM fact_tickets f
            JOIN dim_status s ON f.status_key = s.status_key
        """
        result = (
            self.db.query(
                func.sum(
                    case((DimStatus.is_resolved == False, 1), else_=0)
                ).label("open_count"),
                func.sum(
                    case((DimStatus.is_resolved == True, 1), else_=0)
                ).label("resolved_count"),
                func.count(FactTicket.ticket_key).label("total")
            )
            .join(DimStatus, FactTicket.status_key == DimStatus.status_key)
            .first()
        )
        return {
            "open_count":     int(result.open_count or 0),
            "resolved_count": int(result.resolved_count or 0),
            "total":          int(result.total or 0)
        }

    def get_weekend_vs_weekday(self) -> dict:
        """
        Returns ticket counts split by weekend vs weekday submission.
        Answers: 'do users submit tickets outside business hours?'
        Useful for staffing and SLA planning.
        """
        results = (
            self.db.query(
                DimDate.is_weekend,
                func.count(FactTicket.ticket_key).label("ticket_count")
            )
            .join(DimDate, FactTicket.date_key == DimDate.date_key)
            .group_by(DimDate.is_weekend)
            .all()
        )
        breakdown = {"weekday": 0, "weekend": 0}
        for r in results:
            key = "weekend" if r.is_weekend else "weekday"
            breakdown[key] = r.ticket_count
        return breakdown
