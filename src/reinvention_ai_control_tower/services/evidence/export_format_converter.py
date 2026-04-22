"""Format converters: JSON → CSV, JSON → PDF."""

from __future__ import annotations

import csv
import json
import logging
from io import StringIO
from typing import Any

logger = logging.getLogger(__name__)

try:
    from reportlab.lib.pagesizes import letter
    from reportlab.platypus import SimpleDocTemplate, Table, TableStyle, Paragraph, Spacer
    from reportlab.lib.styles import getSampleStyleSheet
    from reportlab.lib import colors
except ImportError:
    # reportlab may be installed later in a running dev environment.
    # Keep placeholders and attempt a lazy import at conversion time.
    letter = None
    Table = None
    TableStyle = None
    Paragraph = None
    Spacer = None
    getSampleStyleSheet = None
    colors = None
    SimpleDocTemplate = None


def _ensure_reportlab() -> None:
    """Ensure reportlab symbols are loaded, allowing late installs without stale imports."""
    global letter, Table, TableStyle, Paragraph, Spacer, getSampleStyleSheet, colors, SimpleDocTemplate
    if SimpleDocTemplate is not None:
        return

    try:
        from reportlab.lib.pagesizes import letter as _letter
        from reportlab.platypus import (
            SimpleDocTemplate as _SimpleDocTemplate,
            Table as _Table,
            TableStyle as _TableStyle,
            Paragraph as _Paragraph,
            Spacer as _Spacer,
        )
        from reportlab.lib.styles import getSampleStyleSheet as _getSampleStyleSheet
        from reportlab.lib import colors as _colors
    except ImportError as exc:
        raise ImportError(
            "reportlab is not installed. Install it with: pip install reportlab"
        ) from exc

    letter = _letter
    Table = _Table
    TableStyle = _TableStyle
    Paragraph = _Paragraph
    Spacer = _Spacer
    getSampleStyleSheet = _getSampleStyleSheet
    colors = _colors
    SimpleDocTemplate = _SimpleDocTemplate



def json_to_csv(json_str: str, export_type: str) -> str:
    """Convert JSON export to CSV format.

    Flattens the structure: if data is a list of events, creates one CSV row per event.
    If data is a single object, creates a single-row CSV.
    """
    try:
        data = json.loads(json_str)
    except json.JSONDecodeError as e:
        logger.error("Invalid JSON for CSV conversion: %s", e)
        raise ValueError(f"Invalid JSON: {e}")

    events: list[dict[str, Any]] = []
    if isinstance(data, dict):
        # Single object export
        if "events" in data and isinstance(data["events"], list):
            events = data["events"]
        else:
            events = [data]
    elif isinstance(data, list):
        events = data
    else:
        raise ValueError(f"Unexpected data type for CSV: {type(data)}")

    if not events:
        return ""  # empty CSV

    # Flatten each event: extract all keys at all nesting levels
    flattened: list[dict[str, Any]] = []
    for event in events:
        flat = _flatten_dict(event)
        flattened.append(flat)

    if not flattened:
        return ""

    # Write CSV
    output = StringIO()
    fieldnames = sorted(set().union(*[set(row.keys()) for row in flattened]))
    writer = csv.DictWriter(output, fieldnames=fieldnames)
    writer.writeheader()
    writer.writerows(flattened)
    return output.getvalue()



def json_to_pdf(json_str: str, export_type: str, export_id: str) -> bytes:
    """Convert JSON export to PDF format using ReportLab.

    Renders as a multi-page table with header metadata.
    """
    _ensure_reportlab()

    try:
        data = json.loads(json_str)
    except json.JSONDecodeError as e:
        logger.error("Invalid JSON for PDF conversion: %s", e)
        raise ValueError(f"Invalid JSON: {e}")

    # Extract metadata from the root object if present
    title = export_type
    if isinstance(data, dict):
        title = data.get("export_type", export_type)

    # Build the PDF document in memory
    from io import BytesIO

    pdf_buffer = BytesIO()
    doc = SimpleDocTemplate(pdf_buffer, pagesize=letter)
    elements = []
    styles = getSampleStyleSheet()

    # Title
    elements.append(Paragraph(f"Export: {title}", styles["Title"]))
    elements.append(Paragraph(f"Export ID: {export_id}", styles["Normal"]))
    elements.append(Spacer(1, 0.3))

    # Metadata section
    if isinstance(data, dict):
        # Extract checksum (may be called checksum_sha256 in result dict)
        checksum = data.get("checksum_sha256", data.get("checksum", "N/A"))
        if isinstance(checksum, str) and len(checksum) > 16:
            checksum = checksum[:16] + "..."
        
        metadata_rows = [
            ["Key", "Value"],
            ["Export Type", data.get("export_type", "unknown")],
            ["Generated", data.get("generated_at", "unknown")],
            ["Record Count", str(data.get("record_count", 0))],
            ["Checksum", checksum],
        ]
        metadata_table = Table(metadata_rows, colWidths=[2 * 72, 4 * 72])
        metadata_table.setStyle(
            TableStyle(
                [
                    ("BACKGROUND", (0, 0), (-1, 0), colors.grey),
                    ("TEXTCOLOR", (0, 0), (-1, 0), colors.whitesmoke),
                    ("ALIGN", (0, 0), (-1, -1), "LEFT"),
                    ("FONTNAME", (0, 0), (-1, 0), "Helvetica-Bold"),
                    ("FONTSIZE", (0, 0), (-1, 0), 10),
                    ("BOTTOMPADDING", (0, 0), (-1, 0), 12),
                    ("BACKGROUND", (0, 1), (-1, -1), colors.beige),
                    ("GRID", (0, 0), (-1, -1), 1, colors.black),
                ]
            )
        )
        elements.append(metadata_table)
        elements.append(Spacer(1, 0.4))

    # Events table (if present)
    if isinstance(data, dict) and "events" in data:
        events = data["events"]
        if events:
            event_rows = [["ID", "Type", "Time", "Status", "Category"][:5]]
            for idx, event in enumerate(events[:100]):  # limit to 100 rows
                flat = _flatten_dict(event) if isinstance(event, dict) else {"value": str(event)}
                # Use actual normalized event field names
                event_type = flat.get("event_type", "N/A")
                event_time = flat.get("event_time", "N/A")
                # Format timestamp to just date/time portion if it's ISO format
                if isinstance(event_time, str) and "T" in event_time:
                    event_time = event_time.split(".")[0]  # Remove microseconds
                status = flat.get("status", "N/A")
                category = flat.get("event_category", "N/A")
                event_rows.append(
                    [
                        str(idx + 1),
                        str(event_type)[:20],
                        str(event_time)[:19],
                        str(status)[:12],
                        str(category)[:15],
                    ]
                )
            event_table = Table(event_rows, colWidths=[0.6 * 72, 1.2 * 72, 1.8 * 72, 1.2 * 72, 1.2 * 72])
            event_table.setStyle(
                TableStyle(
                    [
                        ("BACKGROUND", (0, 0), (-1, 0), colors.grey),
                        ("TEXTCOLOR", (0, 0), (-1, 0), colors.whitesmoke),
                        ("ALIGN", (0, 0), (-1, -1), "LEFT"),
                        ("FONTNAME", (0, 0), (-1, 0), "Helvetica-Bold"),
                        ("FONTSIZE", (0, 0), (-1, 0), 9),
                        ("BOTTOMPADDING", (0, 0), (-1, 0), 8),
                        ("BACKGROUND", (0, 1), (-1, -1), colors.lightgrey),
                        ("GRID", (0, 0), (-1, -1), 0.5, colors.grey),
                        ("FONTSIZE", (0, 1), (-1, -1), 8),
                    ]
                )
            )
            elements.append(event_table)

    # Build the PDF
    doc.build(elements)
    pdf_bytes = pdf_buffer.getvalue()
    pdf_buffer.close()
    return pdf_bytes


def _flatten_dict(d: dict[str, Any], parent_key: str = "", sep: str = ".") -> dict[str, Any]:
    """Flatten nested dict for CSV output."""
    items: list[tuple[str, Any]] = []
    for k, v in d.items():
        new_key = f"{parent_key}{sep}{k}" if parent_key else k
        if isinstance(v, dict):
            items.extend(_flatten_dict(v, new_key, sep=sep).items())
        elif isinstance(v, (list, tuple)):
            items.append((new_key, json.dumps(v)))  # serialize lists as JSON strings
        else:
            items.append((new_key, v))
    return dict(items)
