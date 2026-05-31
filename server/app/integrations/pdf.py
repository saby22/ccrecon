import io

from app.observability.tracing import traced


class PDFExtractor:
    """pdfplumber wrapper for statement text extraction."""

    @traced("pdf_extract")
    def extract_text(self, file_bytes: bytes, password: str | None = None) -> str:
        import pdfplumber
        with pdfplumber.open(io.BytesIO(file_bytes), password=password) as pdf:
            return "\n".join(page.extract_text() or "" for page in pdf.pages)
