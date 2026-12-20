"""Generate illustrated Russian PDF guide for safe Read-Only T-Invest portfolio sync."""

from __future__ import annotations

from pathlib import Path

from PIL import Image, ImageDraw, ImageFont
from reportlab.lib import colors
from reportlab.lib.enums import TA_CENTER, TA_LEFT
from reportlab.lib.pagesizes import A4
from reportlab.lib.styles import ParagraphStyle, getSampleStyleSheet
from reportlab.lib.units import mm
from reportlab.pdfbase import pdfmetrics
from reportlab.pdfbase.pdfmetrics import registerFontFamily
from reportlab.pdfbase.ttfonts import TTFont
from reportlab.platypus import (
    Image as RLImage,
)
from reportlab.platypus import (
    PageBreak,
    Paragraph,
    SimpleDocTemplate,
    Spacer,
    Table,
    TableStyle,
)

ROOT = Path(__file__).resolve().parents[1]
TMP_DIR = ROOT / "tmp" / "pdfs"
OUT_DIR = ROOT / "output" / "pdf"
OUT_PDF = OUT_DIR / "tinvest_portfolio_setup_guide.pdf"

FONT_REG_PATH = "/System/Library/Fonts/Supplemental/Arial.ttf"
FONT_BOLD_PATH = "/System/Library/Fonts/Supplemental/Arial Bold.ttf"
FONT_ITALIC_PATH = "/System/Library/Fonts/Supplemental/Arial Italic.ttf"

# Palette
C_DARK = "#0F172A"
C_TEXT = "#1E293B"
C_MUTED = "#64748B"
C_YELLOW = "#FFDD2D"
C_GREEN = "#059669"
C_GREEN_BG = "#ECFDF5"
C_RED = "#DC2626"
C_RED_BG = "#FEF2F2"
C_BLUE = "#2563EB"
C_BLUE_BG = "#EFF6FF"
C_BORDER = "#CBD5E1"
C_BG_SOFT = "#F8FAFC"


def _pil_font(size: int, *, bold: bool = False) -> ImageFont.FreeTypeFont:
    path = FONT_BOLD_PATH if bold else FONT_REG_PATH
    return ImageFont.truetype(path, size=size)


def _rounded(
    draw: ImageDraw.ImageDraw,
    box: tuple[int, int, int, int],
    *,
    radius: int = 16,
    fill: str = "#FFFFFF",
    outline: str | None = None,
    width: int = 2,
) -> None:
    draw.rounded_rectangle(box, radius=radius, fill=fill, outline=outline, width=width)


def _badge_circle(
    draw: ImageDraw.ImageDraw,
    cx: int,
    cy: int,
    text: str,
    *,
    bg: str = C_BLUE,
    r: int = 20,
) -> None:
    draw.ellipse((cx - r, cy - r, cx + r, cy + r), fill=bg, outline="#FFFFFF", width=3)
    f = _pil_font(20, bold=True)
    bbox = draw.textbbox((0, 0), text, font=f)
    tw, th = bbox[2] - bbox[0], bbox[3] - bbox[1]
    draw.text((cx - tw / 2, cy - th / 2 - 2), text, fill="#FFFFFF", font=f)


def _make_step1_settings(out_path: Path) -> None:
    """Screenshot 1: T-Bank Invest settings -> API Tokens section."""
    w, h = 1400, 740
    img = Image.new("RGB", (w, h), "#F1F5F9")
    d = ImageDraw.Draw(img)

    # Browser chrome
    _rounded(d, (20, 20, w - 20, h - 20), radius=20, fill="#FFFFFF", outline="#CBD5E1", width=2)
    d.rectangle((22, 22, w - 22, 76), fill="#E2E8F0")
    for idx, col in enumerate(("#EF4444", "#F59E0B", "#22C55E")):
        d.ellipse((46 + idx * 26, 42, 62 + idx * 26, 58), fill=col)
    _rounded(d, (160, 34, 880, 66), radius=12, fill="#FFFFFF", outline="#CBD5E1", width=1)
    d.text((184, 39), "https://www.tbank.ru/invest/settings/api/", fill="#334155", font=_pil_font(20))

    # Top T-Bank header bar
    d.rectangle((22, 76, w - 22, 152), fill="#FFFFFF")
    d.line((22, 152, w - 22, 152), fill="#E2E8F0", width=2)
    _rounded(d, (56, 94, 108, 134), radius=10, fill=C_YELLOW)
    d.text((73, 99), "T", fill="#111827", font=_pil_font(26, bold=True))
    d.text((124, 101), "Т-Инвестиции", fill="#0F172A", font=_pil_font(26, bold=True))
    for i, nav in enumerate(("Портфель", "Каталог", "Терминал", "Настройки")):
        col = "#0F172A" if i == 3 else "#64748B"
        d.text((400 + i * 165, 103), nav, fill=col, font=_pil_font(21, bold=(i == 3)))
    d.line((892, 150, 1012, 150), fill=C_YELLOW, width=5)

    # Sidebar
    _rounded(d, (56, 184, 356, 680), radius=16, fill="#F8FAFC", outline="#E2E8F0", width=2)
    items = (
        ("Профиль и безопасность", False),
        ("Тариф и комиссии", False),
        ("Уведомления", False),
        ("Токены T-Invest API", True),
        ("Налоги и справки", False),
        ("Подтверждение сделок", False),
    )
    y = 212
    for label, active in items:
        if active:
            _rounded(d, (72, y - 8, 340, y + 40), radius=10, fill=C_YELLOW)
        d.text((90, y + 2), label, fill="#0F172A" if active else "#475569", font=_pil_font(20, bold=active))
        y += 66
    _badge_circle(d, 352, 424, "1", bg=C_BLUE)

    # Main content card
    _rounded(d, (392, 184, w - 56, 680), radius=16, fill="#FFFFFF", outline="#E2E8F0", width=2)
    d.text((430, 218), "Токены T-Invest API", fill="#0F172A", font=_pil_font(30, bold=True))
    d.text(
        (430, 264),
        "Используйте токен «Только чтение» для безопасной синхронизации портфеля.",
        fill="#475569",
        font=_pil_font(20),
    )

    # Highlighted Create token button
    _rounded(d, (430, 326, 740, 392), radius=14, fill=C_YELLOW, outline=C_BLUE, width=4)
    d.text((488, 345), "+ Создать токен", fill="#0F172A", font=_pil_font(24, bold=True))
    _badge_circle(d, 740, 326, "2", bg=C_BLUE)

    # Hint callout arrow to button
    _rounded(d, (780, 316, w - 92, 404), radius=12, fill=C_BLUE_BG, outline=C_BLUE, width=2)
    d.text((804, 332), "Нажмите сюда для выпуска", fill="#1E3A8A", font=_pil_font(20, bold=True))
    d.text((804, 362), "нового API-ключа (занимает 30 сек.)", fill="#1E40AF", font=_pil_font(18))

    # Existing tokens table placeholder
    _rounded(d, (430, 440, w - 92, 640), radius=12, fill="#F8FAFC", outline="#E2E8F0", width=2)
    d.text((456, 462), "Ваши активные токены", fill="#334155", font=_pil_font(20, bold=True))
    d.line((456, 498, w - 118, 498), fill="#CBD5E1", width=2)
    d.text((456, 518), "Мониторинг портфеля (Read-Only)", fill="#0F172A", font=_pil_font(19, bold=True))
    _rounded(d, (870, 514, 1060, 550), radius=10, fill=C_GREEN_BG, outline=C_GREEN, width=2)
    d.text((892, 521), "Только чтение", fill=C_GREEN, font=_pil_font(18, bold=True))
    d.text((1110, 520), "Отозвать", fill=C_RED, font=_pil_font(18, bold=True))
    d.text((456, 578), "Любой ключ можно мгновенно отозвать в этом разделе.", fill="#64748B", font=_pil_font(18))

    img.save(out_path)


def _make_step2_readonly_modal(out_path: Path) -> None:
    """Screenshot 2: Create Token modal highlighting Read-Only vs Full Access warning."""
    w, h = 1400, 820
    img = Image.new("RGB", (w, h), "#E2E8F0")
    d = ImageDraw.Draw(img)

    # Modal window
    _rounded(d, (110, 30, w - 110, h - 30), radius=24, fill="#FFFFFF", outline="#94A3B8", width=2)
    d.text((160, 72), "Создание нового токена T-Invest API", fill="#0F172A", font=_pil_font(30, bold=True))
    d.text((160, 118), "Укажите название, выберите счета и СТРОГО уровень «Только чтение».", fill="#475569", font=_pil_font(20))

    # Name field
    d.text((160, 174), "1. Название токена", fill="#0F172A", font=_pil_font(20, bold=True))
    _rounded(d, (160, 208, 760, 260), radius=12, fill="#F8FAFC", outline="#CBD5E1", width=2)
    d.text((182, 221), "Бот @ost_ap_bot (мониторинг портфеля)", fill="#0F172A", font=_pil_font(20))

    # Access level boxes
    d.text((160, 288), "2. Уровень доступа (КРИТИЧЕСКИ ВАЖНО)", fill="#0F172A", font=_pil_font(20, bold=True))

    # Read-Only box (GREEN)
    _rounded(d, (160, 326, 700, 466), radius=16, fill=C_GREEN_BG, outline=C_GREEN, width=4)
    d.ellipse((190, 360, 226, 396), fill=C_GREEN)
    d.text((200, 363), "V", fill="#FFFFFF", font=_pil_font(20, bold=True))
    d.text((246, 350), "Только чтение (Read-Only)", fill="#065F46", font=_pil_font(23, bold=True))
    d.text((246, 386), "Можно: видеть счета, позиции и сделки.", fill="#047857", font=_pil_font(18))
    d.text((246, 414), "Нельзя: покупать, продавать и выводить.", fill="#047857", font=_pil_font(18))
    _badge_circle(d, 700, 326, "1", bg=C_GREEN)

    # Full Access box (RED WARNING)
    _rounded(d, (740, 326, w - 160, 466), radius=16, fill=C_RED_BG, outline=C_RED, width=3)
    d.ellipse((770, 360, 806, 396), fill="#FFFFFF", outline=C_RED, width=3)
    d.text((781, 364), "X", fill=C_RED, font=_pil_font(19, bold=True))
    d.text((826, 350), "Полный доступ (Full Access)", fill="#991B1B", font=_pil_font(22, bold=True))
    d.text((826, 386), "НЕ ВЫБИРАЙТЕ! Бот автоматически", fill="#B91C1C", font=_pil_font(18, bold=True))
    d.text((826, 414), "отклонит такой токен ради защиты.", fill="#B91C1C", font=_pil_font(18))

    # Account selection
    d.text((160, 498), "3. Выберите нужные счета (можно выбрать только один счёт)", fill="#0F172A", font=_pil_font(20, bold=True))
    _rounded(d, (160, 534, w - 160, 616), radius=12, fill="#F8FAFC", outline=C_BLUE, width=2)
    _rounded(d, (186, 558, 218, 590), radius=6, fill=C_BLUE)
    d.text((194, 560), "V", fill="#FFFFFF", font=_pil_font(18, bold=True))
    d.text((236, 560), "Основной брокерский счёт (2241***) - Только чтение", fill="#0F172A", font=_pil_font(20, bold=True))
    _badge_circle(d, w - 160, 534, "2", bg=C_BLUE)

    # Generated token copy bar
    d.text((160, 646), "4. Скопируйте готовый токен (начинается с t.)", fill="#0F172A", font=_pil_font(20, bold=True))
    _rounded(d, (160, 682, 920, 744), radius=12, fill="#0F172A")
    d.text((186, 699), "t.AbCdEfGhIjKlMnOpQrStUvWxYz_EXAMPLE_DO_NOT_SHARE", fill="#38BDF8", font=_pil_font(21, bold=True))
    _rounded(d, (944, 682, w - 160, 744), radius=12, fill=C_YELLOW, outline=C_BLUE, width=3)
    d.text((998, 699), "Скопировать", fill="#0F172A", font=_pil_font(22, bold=True))
    _badge_circle(d, w - 160, 682, "3", bg=C_BLUE)

    img.save(out_path)


def _make_step3_telegram_connect(out_path: Path) -> None:
    """Screenshot 3: Private Telegram DM /connect flow with auto-deletion."""
    w, h = 1400, 760
    img = Image.new("RGB", (w, h), "#0E1621")
    d = ImageDraw.Draw(img)

    # Telegram header
    d.rectangle((0, 0, w, 92), fill="#17212B")
    d.ellipse((34, 18, 90, 74), fill="#2563EB")
    d.text((49, 28), "O", fill="#FFFFFF", font=_pil_font(28, bold=True))
    d.text((112, 22), "@ost_ap_bot (Личные сообщения)", fill="#F8FAFC", font=_pil_font(25, bold=True))
    d.text((112, 54), "Отправляйте токен ТОЛЬКО сюда - НЕ в общий чат группы!", fill="#FACC15", font=_pil_font(18))

    # Deleted message bubble (right)
    _rounded(d, (640, 128, w - 44, 232), radius=18, fill="#1E3A5F", outline="#38BDF8", width=2)
    d.text((674, 146), "Вы отправили:  /connect t.AbCdEf... (удалено)", fill="#93C5FD", font=_pil_font(20, bold=True))
    d.text((674, 182), "Бот автоматически удалил сообщение с токеном из чата", fill="#CBD5E1", font=_pil_font(18))
    _badge_circle(d, 640, 128, "1", bg=C_BLUE)

    # Bot success bubble (left)
    _rounded(d, (44, 272, 920, 622), radius=18, fill="#182533", outline=C_GREEN, width=3)
    d.text((80, 300), "Портфель Т-Инвестиций подключён", fill="#34D399", font=_pil_font(27, bold=True))
    lines = (
        ("Права проверены: строго Read-Only (торговля невозможна).", "#F8FAFC", False),
        ("Стриминг изменений: LIVE (PositionsStream)", "#38BDF8", True),
        ("", "#FFFFFF", False),
        ("Счета:", "#CBD5E1", True),
        ("  2241*** - Основной счёт (Read-Only)", "#E2E8F0", False),
        ("  Позиций: 4   |   Оценка: 485 320.00 руб.", "#F8FAFC", True),
        ("", "#FFFFFF", False),
        ("Команды: /portfolio, /stress, /ask, /disconnect", "#94A3B8", False),
    )
    y = 350
    for txt, col, bold in lines:
        if txt:
            d.text((80, y), txt, fill=col, font=_pil_font(20, bold=bold))
        y += 33
    _badge_circle(d, 920, 272, "2", bg=C_GREEN)

    # Security callout on the right
    _rounded(d, (960, 330, w - 44, 570), radius=16, fill="#1E293B", outline=C_YELLOW, width=2)
    d.text((990, 356), "Авто-проверка безопасности:", fill=C_YELLOW, font=_pil_font(20, bold=True))
    d.text((990, 398), "1. Full Access -> отказ!", fill="#FCA5A5", font=_pil_font(19))
    d.text((990, 434), "2. Сообщение -> сразу удалено", fill="#F8FAFC", font=_pil_font(19))
    d.text((990, 470), "3. Ключ -> зашифрован (AAD)", fill="#F8FAFC", font=_pil_font(19))
    d.text((990, 506), "4. В группе -> суммы скрыты", fill="#86EFAC", font=_pil_font(19))

    # Input bar
    d.rectangle((0, h - 84, w, h), fill="#17212B")
    _rounded(d, (34, h - 66, w - 120, h - 18), radius=22, fill="#242F3D")
    d.text((62, h - 55), "/connect t.ВАШ_READ_ONLY_ТОКЕН", fill="#64748B", font=_pil_font(21))
    d.ellipse((w - 92, h - 66, w - 44, h - 18), fill=C_BLUE)
    d.text((w - 75, h - 56), ">", fill="#FFFFFF", font=_pil_font(24, bold=True))

    img.save(out_path)


def _make_step4_live_portfolio(out_path: Path) -> None:
    """Screenshot 4: Live /portfolio card in DM + real-time trade push + privacy in group."""
    w, h = 1400, 740
    img = Image.new("RGB", (w, h), "#0E1621")
    d = ImageDraw.Draw(img)

    # Left panel: DM /portfolio
    d.text((48, 28), "В личке с @ost_ap_bot (полный срез)", fill="#34D399", font=_pil_font(22, bold=True))
    _rounded(d, (44, 68, 720, 520), radius=18, fill="#182533", outline="#334155", width=2)
    d.text((78, 96), "Портфель Т-Инвестиций", fill="#F8FAFC", font=_pil_font(26, bold=True))
    d.text((78, 134), "LIVE (PositionsStream) - обновлено 13:42:05 МСК", fill="#38BDF8", font=_pil_font(18))
    d.text((78, 174), "Всего: 485 320.00 руб.", fill="#F8FAFC", font=_pil_font(22, bold=True))
    d.text((78, 208), "Свободные деньги: 85 120.00 руб.", fill="#CBD5E1", font=_pil_font(20))
    d.text((78, 240), "Ожидаемый P&L: +14 840.00 руб.", fill="#34D399", font=_pil_font(20, bold=True))
    d.line((78, 282, 684, 282), fill="#334155", width=2)
    d.text((78, 300), "Позиции:", fill="#94A3B8", font=_pil_font(19, bold=True))
    pos_lines = (
        "SBER  LONG  500 шт.  266.00 -> 270.55  (+1.71%)",
        "LKOH  LONG   20 шт.  6 820 -> 6 950    (+1.91%)",
        "GAZP  LONG  800 шт.  129.00 -> 130.80  (+1.40%)",
    )
    y = 338
    for pl in pos_lines:
        d.text((78, y), pl, fill="#E2E8F0", font=_pil_font(19))
        y += 38
    d.text((78, 466), "/ask что с моим портфелем?  |  /disconnect", fill="#64748B", font=_pil_font(17))

    # Right top panel: Real-time push
    d.text((766, 28), "Мгновенный пуш при сделке (PositionsStream)", fill="#38BDF8", font=_pil_font(22, bold=True))
    _rounded(d, (760, 68, w - 44, 300), radius=18, fill="#182533", outline=C_BLUE, width=3)
    d.text((796, 96), "Т-Инвестиции - Открыта позиция", fill="#F8FAFC", font=_pil_font(24, bold=True))
    d.text((796, 140), "SBER (LONG) - Основной счёт", fill="#34D399", font=_pil_font(21, bold=True))
    d.text((796, 178), "Объём: 100 шт. по ~270.55 руб.", fill="#E2E8F0", font=_pil_font(20))
    d.text((796, 218), "Срез портфеля обновлён автоматически (~1-2 сек).", fill="#94A3B8", font=_pil_font(18))

    # Right bottom panel: Group privacy guard
    d.text((766, 336), "В общем чате группы (защита приватности)", fill=C_YELLOW, font=_pil_font(22, bold=True))
    _rounded(d, (760, 376, w - 44, 520), radius=18, fill="#182533", outline=C_YELLOW, width=2)
    d.text((796, 404), "Портфель Т-Инвестиций подключён", fill="#F8FAFC", font=_pil_font(22, bold=True))
    d.text((796, 442), "Суммы, лоты и P&L скрыты в общем чате.", fill="#CBD5E1", font=_pil_font(19))
    d.text((796, 474), "Откройте личку @ost_ap_bot -> /portfolio", fill="#93C5FD", font=_pil_font(19))

    # Bottom banner: disconnect & revoke
    _rounded(d, (44, 566, w - 44, 696), radius=16, fill="#1E293B", outline="#475569", width=2)
    d.text((78, 594), "Как отключиться в любой момент:", fill=C_YELLOW, font=_pil_font(22, bold=True))
    d.text(
        (78, 636),
        "1) Отправьте /disconnect боту - ключ, стрим и кэш позиций удаляются сразу.  "
        "2) При желании отзовите токен в настройках Т-Инвестиций.",
        fill="#E2E8F0",
        font=_pil_font(19),
    )

    img.save(out_path)


def _register_fonts() -> None:
    pdfmetrics.registerFont(TTFont("ArialRU", FONT_REG_PATH))
    pdfmetrics.registerFont(TTFont("ArialRU-Bold", FONT_BOLD_PATH))
    pdfmetrics.registerFont(TTFont("ArialRU-Italic", FONT_ITALIC_PATH))
    registerFontFamily(
        "ArialRU",
        normal="ArialRU",
        bold="ArialRU-Bold",
        italic="ArialRU-Italic",
        boldItalic="ArialRU-Bold",
    )


def _page_chrome(canvas: object, doc: object) -> None:
    canvas.saveState()  # type: ignore[attr-defined]
    page_w, page_h = A4
    canvas.setStrokeColor(colors.HexColor(C_BORDER))  # type: ignore[attr-defined]
    canvas.setLineWidth(0.6)  # type: ignore[attr-defined]
    canvas.line(18 * mm, page_h - 14 * mm, page_w - 18 * mm, page_h - 14 * mm)  # type: ignore[attr-defined]
    canvas.setFont("ArialRU", 8.5)  # type: ignore[attr-defined]
    canvas.setFillColor(colors.HexColor(C_MUTED))  # type: ignore[attr-defined]
    canvas.drawString(18 * mm, page_h - 11.5 * mm, "Инструкция: Read-Only подключение портфеля Т-Инвестиций (@ost_ap_bot)")  # type: ignore[attr-defined]
    canvas.line(18 * mm, 14 * mm, page_w - 18 * mm, 14 * mm)  # type: ignore[attr-defined]
    canvas.drawString(18 * mm, 9 * mm, "Безопасная синхронизация в реальном времени (PositionsStream)")  # type: ignore[attr-defined]
    canvas.drawRightString(page_w - 18 * mm, 9 * mm, f"Стр. {doc.page}")  # type: ignore[attr-defined]
    canvas.restoreState()  # type: ignore[attr-defined]


def _callout(text: str, *, bg: str, border: str, style: ParagraphStyle) -> Table:
    tbl = Table([[Paragraph(text, style)]], colWidths=[174 * mm])
    tbl.setStyle(
        TableStyle(
            [
                ("BACKGROUND", (0, 0), (-1, -1), colors.HexColor(bg)),
                ("BOX", (0, 0), (-1, -1), 1.0, colors.HexColor(border)),
                ("LEFTPADDING", (0, 0), (-1, -1), 10),
                ("RIGHTPADDING", (0, 0), (-1, -1), 10),
                ("TOPPADDING", (0, 0), (-1, -1), 8),
                ("BOTTOMPADDING", (0, 0), (-1, -1), 8),
            ]
        )
    )
    return tbl


def build_pdf() -> Path:
    TMP_DIR.mkdir(parents=True, exist_ok=True)
    OUT_DIR.mkdir(parents=True, exist_ok=True)

    s1 = TMP_DIR / "step1_settings.png"
    s2 = TMP_DIR / "step2_readonly_modal.png"
    s3 = TMP_DIR / "step3_telegram_connect.png"
    s4 = TMP_DIR / "step4_live_portfolio.png"
    _make_step1_settings(s1)
    _make_step2_readonly_modal(s2)
    _make_step3_telegram_connect(s3)
    _make_step4_live_portfolio(s4)

    _register_fonts()
    styles = getSampleStyleSheet()
    st_cover = ParagraphStyle(
        "Cover",
        parent=styles["Title"],
        fontName="ArialRU-Bold",
        fontSize=24,
        leading=30,
        textColor=colors.HexColor(C_DARK),
        alignment=TA_LEFT,
        spaceAfter=10,
    )
    st_sub = ParagraphStyle(
        "Sub",
        parent=styles["Normal"],
        fontName="ArialRU",
        fontSize=11.5,
        leading=16,
        textColor=colors.HexColor(C_MUTED),
        spaceAfter=14,
    )
    st_h1 = ParagraphStyle(
        "H1",
        parent=styles["Heading1"],
        fontName="ArialRU-Bold",
        fontSize=14.5,
        leading=18.5,
        textColor=colors.HexColor(C_DARK),
        spaceBefore=2,
        spaceAfter=5,
    )
    st_body = ParagraphStyle(
        "Body",
        parent=styles["Normal"],
        fontName="ArialRU",
        fontSize=10.0,
        leading=13.8,
        textColor=colors.HexColor(C_TEXT),
        spaceAfter=5,
    )
    st_small = ParagraphStyle(
        "Small",
        parent=styles["Normal"],
        fontName="ArialRU-Italic",
        fontSize=8.7,
        leading=11.5,
        textColor=colors.HexColor(C_MUTED),
        alignment=TA_CENTER,
        spaceAfter=6,
    )
    st_callout = ParagraphStyle(
        "Callout",
        parent=st_body,
        fontSize=9.8,
        leading=14,
        spaceAfter=0,
    )

    story: list[object] = []

    # Page 1: Cover + Security guarantees
    accent = Table(
        [[Paragraph("READ-ONLY ИНТЕГРАЦИЯ Т-ИНВЕСТИЦИЙ", ParagraphStyle("Tag", fontName="ArialRU-Bold", fontSize=9.2, textColor=colors.HexColor(C_DARK)))]],
        colWidths=[96 * mm],
        hAlign="LEFT",
    )
    accent.setStyle(
        TableStyle(
            [
                ("BACKGROUND", (0, 0), (-1, -1), colors.HexColor(C_YELLOW)),
                ("LEFTPADDING", (0, 0), (-1, -1), 8),
                ("TOPPADDING", (0, 0), (-1, -1), 4),
                ("BOTTOMPADDING", (0, 0), (-1, -1), 4),
            ]
        )
    )
    story.extend([Spacer(1, 8 * mm), accent, Spacer(1, 5 * mm)])
    story.append(Paragraph("Подключение портфеля Т-Инвестиций к @ost_ap_bot", st_cover))
    story.append(
        Paragraph(
            "Пошаговая инструкция со скриншотами: как безопасно выпустить ключ «Только чтение», "
            "подключить автоматическое зеркалирование позиций в реальном времени (PositionsStream) "
            "и управлять доступом.",
            st_sub,
        )
    )
    story.append(Spacer(1, 4 * mm))

    sec_rows = [
        [Paragraph("<b>Уровень защиты</b>", st_callout), Paragraph("<b>Как это работает на практике</b>", st_callout)],
        [
            Paragraph("<b>1. Только чтение на стороне Т-Банка</b>", st_callout),
            Paragraph("Токен Read-Only физически не имеет прав покупать, продавать, отменять заявки или выводить деньги. Это гарантируется серверами Т-Инвестиций.", st_callout),
        ],
        [
            Paragraph("<b>2. Жёсткий отказ от Full Access</b>", st_callout),
            Paragraph("При подключении бот проверяет права каждого счёта через GetAccounts. Если обнаружен торговый доступ (Full Access), ключ сразу отклоняется и не сохраняется.", st_callout),
        ],
        [
            Paragraph("<b>3. Автоудаление из чата</b>", st_callout),
            Paragraph("Как только вы отправляете /connect t...., бот мгновенно удаляет сообщение с токеном через Telegram API, чтобы ключ не оставался в истории переписки.", st_callout),
        ],
        [
            Paragraph("<b>4. Шифрование с привязкой к user_id</b>", st_callout),
            Paragraph("Ключ хранится в зашифрованном виде (HMAC-SHA256 CTR + Encrypt-then-MAC, AAD=user_id). Мастер-ключ лежит отдельно с правами 0600.", st_callout),
        ],
        [
            Paragraph("<b>5. Приватность в общей группе</b>", st_callout),
            Paragraph("Реальные суммы, лотность и P&amp;L в рублях отображаются только в личке с ботом. В общем чате канала они автоматически скрываются.", st_callout),
        ],
        [
            Paragraph("<b>6. Мгновенное отключение</b>", st_callout),
            Paragraph("Команда /disconnect немедленно удаляет токен, кэш позиций и останавливает стрим. Вы также можете отозвать ключ в приложении Т-Инвестиций в 1 клик.", st_callout),
        ],
    ]
    sec_tbl = Table(sec_rows, colWidths=[56 * mm, 118 * mm])
    sec_tbl.setStyle(
        TableStyle(
            [
                ("BACKGROUND", (0, 0), (-1, 0), colors.HexColor("#E2E8F0")),
                ("GRID", (0, 0), (-1, -1), 0.5, colors.HexColor(C_BORDER)),
                ("VALIGN", (0, 0), (-1, -1), "TOP"),
                ("LEFTPADDING", (0, 0), (-1, -1), 8),
                ("RIGHTPADDING", (0, 0), (-1, -1), 8),
                ("TOPPADDING", (0, 0), (-1, -1), 6),
                ("BOTTOMPADDING", (0, 0), (-1, -1), 6),
            ]
        )
    )
    story.append(sec_tbl)
    story.append(Spacer(1, 6 * mm))
    story.append(
        _callout(
            "<b>Что видит бот по Read-Only ключу:</b> состав выбранных счетов, открытые позиции, "
            "среднюю цену входа, текущую оценку и изменения позиций в реальном времени. "
            "<b>Что бот НЕ может:</b> совершать сделки, менять заявки, переводить или выводить средства.",
            bg=C_GREEN_BG,
            border=C_GREEN,
            style=st_callout,
        )
    )
    story.append(Spacer(1, 6 * mm))
    story.append(
        _callout(
            "<b>Время настройки:</b> 1-2 минуты. Рекомендуется выпускать отдельный токен "
            "только для выбранного счёта - это самый удобный и прозрачный вариант.",
            bg=C_BLUE_BG,
            border=C_BLUE,
            style=st_callout,
        )
    )

    # Page 2: Issuing the Read-Only token (Screenshots 1 & 2)
    story.append(PageBreak())
    story.append(Paragraph("Шаг 1. Выпуск Read-Only токена в Т-Инвестициях", st_h1))
    story.append(
        Paragraph(
            "Откройте веб-версию <b>tbank.ru/invest</b> (Настройки -> Токены T-Invest API) или мобильное "
            "приложение Т-Инвестиций (Ещё -> Настройки -> Токены для Open API / T-Invest API). "
            "В разделе API нажмите кнопку <b>«+ Создать токен»</b>.",
            st_body,
        )
    )
    story.append(RLImage(str(s1), width=152 * mm, height=80.3 * mm))
    story.append(Paragraph("Рис. 1. Переход в раздел «Токены T-Invest API» и создание нового ключа.", st_small))

    story.append(Spacer(1, 2 * mm))
    story.append(Paragraph("Шаг 2. Выбор уровня «Только чтение» и нужных счетов", st_h1))
    story.append(
        Paragraph(
            "В открывшемся окне обязательно отметьте <b>«Только чтение» (Read-Only)</b>. "
            "НЕ выбирайте «Полный доступ» - бот автоматически отклонит такой ключ. "
            "Отметьте галочками только те счета, которые хотите отслеживать, и скопируйте готовый токен (начинается с <b>t.</b>).",
            st_body,
        )
    )
    story.append(RLImage(str(s2), width=152 * mm, height=89.0 * mm))
    story.append(Paragraph("Рис. 2. Правильные настройки токена: Read-Only, выбор счёта и копирование ключа.", st_small))

    # Page 3: Connecting in DM + Live Portfolio (Screenshots 3 & 4)
    story.append(PageBreak())
    story.append(Paragraph("Шаг 3. Подключение ключа в личных сообщениях", st_h1))
    story.append(
        Paragraph(
            "Откройте <b>личный чат</b> с ботом <b>@ost_ap_bot</b> (не общий чат группы!) "
            "и отправьте команду с вашим токеном: <b>/connect t.ВАШ_ТОКЕН</b>. "
            "Бот мгновенно удалит сообщение с ключом, проверит права Read-Only, зашифрует токен "
            "и запустит поток реального времени <b>PositionsStream</b>.",
            st_body,
        )
    )
    story.append(RLImage(str(s3), width=152 * mm, height=82.5 * mm))
    story.append(Paragraph("Рис. 3. Безопасное подключение в личке с автоудалением сообщения и проверкой прав.", st_small))

    story.append(Spacer(1, 2 * mm))
    story.append(Paragraph("Шаг 4. Живое зеркало портфеля и уведомления", st_h1))
    story.append(
        Paragraph(
            "После подключения позиции синхронизируются автоматически за 1-2 секунды после каждой сделки. "
            "Используйте <b>/portfolio</b> в личке для полного среза, <b>/stress</b> для стресс-теста, "
            "<b>/ask что с моим портфелем?</b> для анализа позиций, и <b>/disconnect</b> для мгновенного удаления ключа.",
            st_body,
        )
    )
    story.append(RLImage(str(s4), width=152 * mm, height=80.3 * mm))
    story.append(Paragraph("Рис. 4. Просмотр в личке, мгновенный пуш при сделке и скрытие сумм в общей группе.", st_small))

    # Page 4: Commands cheat sheet & FAQ
    story.append(PageBreak())
    story.append(Paragraph("Полезные команды и ответы на частые вопросы", st_h1))
    cmd_rows = [
        [Paragraph("<b>Команда</b>", st_callout), Paragraph("<b>Где работает</b>", st_callout), Paragraph("<b>Что делает</b>", st_callout)],
        [Paragraph("<b>/connect</b>", st_callout), Paragraph("Личка / группа", st_callout), Paragraph("Показывает краткую памятку и присылает этот PDF-файл.", st_callout)],
        [Paragraph("<b>/connect t....</b>", st_callout), Paragraph("ТОЛЬКО личка", st_callout), Paragraph("Удаляет сообщение с токеном, проверяет Read-Only, подключает PositionsStream.", st_callout)],
        [Paragraph("<b>/portfolio</b>", st_callout), Paragraph("Личка / группа", st_callout), Paragraph("В личке показывает полный живой портфель; в группе скрывает суммы и лоты.", st_callout)],
        [Paragraph("<b>/pos</b>", st_callout), Paragraph("Личка / группа", st_callout), Paragraph("Алиас актуального среза позиций из Т-Инвестиций.", st_callout)],
        [Paragraph("<b>/stress</b>", st_callout), Paragraph("Личка / группа", st_callout), Paragraph("Стресс-тест ваших реальных позиций при шоках MOEX (-1% / -3% / -5% / +3%).", st_callout)],
        [Paragraph("<b>/ask что с моим портфелем?</b>", st_callout), Paragraph("Личка / группа", st_callout), Paragraph("ИИ-разбор именно вашего портфеля, рисков и открытых позиций.", st_callout)],
        [Paragraph("<b>/disconnect</b>", st_callout), Paragraph("Личка / группа", st_callout), Paragraph("Удаляет зашифрованный ключ, кэш позиций и останавливает стрим.", st_callout)],
    ]
    cmd_tbl = Table(cmd_rows, colWidths=[48 * mm, 32 * mm, 94 * mm])
    cmd_tbl.setStyle(
        TableStyle(
            [
                ("BACKGROUND", (0, 0), (-1, 0), colors.HexColor("#E2E8F0")),
                ("GRID", (0, 0), (-1, -1), 0.5, colors.HexColor(C_BORDER)),
                ("VALIGN", (0, 0), (-1, -1), "TOP"),
                ("LEFTPADDING", (0, 0), (-1, -1), 8),
                ("RIGHTPADDING", (0, 0), (-1, -1), 8),
                ("TOPPADDING", (0, 0), (-1, -1), 6),
                ("BOTTOMPADDING", (0, 0), (-1, -1), 6),
            ]
        )
    )
    story.append(cmd_tbl)
    story.append(Spacer(1, 7 * mm))

    faq_items = [
        (
            "Что если я случайно отправил токен в общий чат группы?",
            "Бот немедленно удалит сообщение и откажется сохранять ключ. Тем не менее, на всякий случай сразу отзовите этот токен в настройках Т-Инвестиций и выпустите новый Read-Only ключ для личного чата.",
        ),
        (
            "Что если я случайно создал ключ Full Access вместо Read-Only?",
            "Бот проверяет access_level каждого счёта через GetAccounts и автоматически отклоняет любые ключи с правами торговли. Ваши средства остаются защищёнными.",
        ),
        (
            "Увидит ли другой участник группы мой портфель или баланс?",
            "Нет. Все данные изолированы по вашему Telegram user_id. В общем чате бот скрывает рубли, лоты и P&L; полный срез и мгновенные уведомления приходят только вам в личку.",
        ),
        (
            "Как полностью забрать доступ у бота?",
            "1) Отправьте /disconnect боту (ключ и кэш удаляются сразу). 2) В Т-Инвестициях перейдите в Настройки -> Токены T-Invest API и нажмите «Отозвать» рядом с ключом.",
        ),
        (
            "Что происходит при закрытии позиции на брокерском счёте?",
            "Стрим PositionsStream фиксирует изменение за 1-2 секунды, присылает вам уведомление в личку и автоматически записывает закрытую сделку в ваш личный дневник (/journal).",
        ),
    ]
    for q, a in faq_items:
        story.append(Paragraph(f"<b>{q}</b>", ParagraphStyle("FaqQ", parent=st_body, spaceAfter=2)))
        story.append(Paragraph(a, ParagraphStyle("FaqA", parent=st_body, textColor=colors.HexColor("#334155"), leftIndent=6, spaceAfter=6)))

    story.append(Spacer(1, 4 * mm))
    story.append(
        _callout(
            "<b>Важно:</b> никогда не пересылайте свои API-токены третьим лицам и храните их только в личном "
            "менеджере паролей. Для работы с @ost_ap_bot достаточно одного токена «Только чтение».",
            bg=C_RED_BG,
            border=C_RED,
            style=st_callout,
        )
    )

    doc = SimpleDocTemplate(
        str(OUT_PDF),
        pagesize=A4,
        leftMargin=18 * mm,
        rightMargin=18 * mm,
        topMargin=20 * mm,
        bottomMargin=20 * mm,
        title="Подключение портфеля Т-Инвестиций к @ost_ap_bot",
    )
    doc.build(story, onFirstPage=_page_chrome, onLaterPages=_page_chrome)
    return OUT_PDF


if __name__ == "__main__":
    out = build_pdf()
    print(f"PDF generated: {out} ({out.stat().st_size} bytes)")
