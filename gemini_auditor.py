import time
from google import genai
from google.genai import types
from pydantic import BaseModel, Field
import config

# Khởi tạo Gemini Client một lần duy nhất
_client = genai.Client(api_key=config.GEMINI_API_KEY)


# --- ĐỊNH NGHĨA ĐỊNH DẠNG JSON TRẢ VỀ TỪ GEMINI ---
class GeminiAuditResult(BaseModel):
    decision: str = Field(
        description="Quyết định cuối cùng: 'APPROVE' (Đồng ý) hoặc 'REJECT' (Từ chối do rủi ro)"
    )
    confidence_score: int = Field(
        description="Điểm độ tin cậy từ 1 đến 10 dựa trên cấu trúc nến và bối cảnh"
    )
    risk_assessment: str = Field(
        description="Tóm tắt 1 câu về rủi ro nhận thấy (VD: Nến rút chân trên dài, chạm vùng kháng cự...)"
    )
    ai_reasoning: str = Field(
        description="Lý do chi tiết 2-3 câu giải thích tại sao chấp nhận hoặc từ chối"
    )

class GeminiRunnerAuditResult(BaseModel):
    decision: str = Field(
        description="Quyết định gồng lãi Runner: 'HOLD_RUNNER' (tiếp tục bám EMA20) hoặc 'TAKE_PROFIT_NOW' (chốt lời sớm ngay đỉnh do phát hiện xả hàng / phân kỳ)"
    )
    confidence_score: int = Field(
        description="Điểm độ tin cậy từ 1 đến 10 đối với quyết định chốt lời sớm hoặc gồng tiếp"
    )
    risk_assessment: str = Field(
        description="Tóm tắt 1 câu về tín hiệu tạo đỉnh nhận thấy (VD: Nến Shooting Star, phân kỳ âm RSI, Volume cá mập xả...)"
    )
    ai_reasoning: str = Field(
        description="Lý do chi tiết 2-3 câu giải thích tại sao nên chốt ngay hay tiếp tục gồng"
    )



def audit_signal_with_gemini(symbol: str, entry_price: float, rsi: float, adx: float, vol_ratio: float,
                             candles_summary: str, stop_loss: float = None, take_profit: float = None,
                             atr: float = None, strategy_type: str = "SNIPER_TREND",
                             strategy_desc: str = "",
                             exchange_name: str = "binance") -> GeminiAuditResult:
    """
    Gửi bối cảnh giao dịch sang Gemini Flash để thẩm định lại rủi ro cho từng sàn độc lập (Binance / Bybit).
    Tối ưu hóa giải phóng bộ nhớ (Memory-efficient).
    """
    ex_upper = (exchange_name or "binance").upper().strip()
    is_short = strategy_type == "FUTURES_SHORT"
    signal_action = "BÁN KHỐNG (SHORT SIGNAL)" if is_short else "MUA (BUY SIGNAL)"

    if is_short:
        sl_pct_desc = f"+{(stop_loss - entry_price)/entry_price*100:.1f}%" if stop_loss else "N/A"
        tp_pct_desc = f"-{(entry_price - take_profit)/entry_price*100:.1f}%" if take_profit else "N/A"
    else:
        sl_pct_desc = f"-{(entry_price - stop_loss)/entry_price*100:.1f}%" if stop_loss else "N/A"
        tp_pct_desc = f"+{(take_profit - entry_price)/entry_price*100:.1f}%" if take_profit else "N/A"

    sl_info = f"    • Dự kiến Cắt lỗ (SL): ${stop_loss:.2f} ({sl_pct_desc})\n" if stop_loss else ""
    tp_info = f"    • Dự kiến Chốt lời (TP): ${take_profit:.2f} ({tp_pct_desc})\n" if take_profit else ""
    atr_info = f"    • Biến động ATR(14): ${atr:.2f} ({atr/entry_price*100:.1f}% giá)\n" if atr and atr > 0 else ""
    strat_detail_info = f"    • Chiến lược đặc thù kích hoạt: {strategy_desc}\n" if strategy_desc else ""

    if strategy_type == "SIDEWAY_RANGE":
        strat_header = "CHẾ ĐỘ: BẮT ĐÁY BIÊN HỘP SIDEWAY (MEAN REVERSION AT LOWER BOLLINGER BAND)"
        crit_desc = """
    === TIÊU CHÍ THẨM ĐỊNH SIDEWAY RANGE (BẮT ĐÁY BIÊN DƯỚI) ===
    1. CÁC MÔ HÌNH BẮT ĐÁY HỢP LỆ (1 trong 2 mô hình sau đều đạt chuẩn):
       - Mô hình A (Confirmed Reversal Bounce - ETH, XRP, BNB): Nến xanh đảo chiều tăng (Close > Open) bật lên từ dải dưới Lower BB kèm Volume gom đạt chuẩn (>= 0.9x Vol MA). Đây là mô hình gom hàng uy tín có xác suất thắng cao (WinRate 68% - 85%).
       - Mô hình B (Sweep Spring - SOL): Nến rút chân quét thanh khoản đáy (Bullish Wick / Hammer / Pinbar) với râu dưới chiếm >= 40% thân nến và RSI quá bán sâu.
    2. TRÁNH DAO RƠI (FALLING KNIFE): Nếu 3-4 nến gần nhất là nến đỏ thân dài liên tục phá thủng mọi hỗ trợ mà không có bất kỳ dấu hiệu chững lại hay nến xanh hồi phục nào -> Chọn ngay 'REJECT' (Điểm < 7).
    3. ĐIỀU KIỆN 'APPROVE': Phê duyệt 'APPROVE' (Điểm >= 7.5 - 8.0) khi giá chững đà giảm, chạm biên dưới Bollinger Band, có nến xanh xác nhận hoặc râu rút chân gom hàng an toàn.
        """
    elif strategy_type == "FUTURES_SHORT":
        strat_header = "CHẾ ĐỘ: BÁN KHỐNG FUTURES (FUTURES SHORT DOWNTREND & RESISTANCE REJECTION)"
        crit_desc = """
    === TIÊU CHÍ THẨM ĐỊNH FUTURES SHORT (BÁN KHỐNG) ===
    1. CÁC MÔ HÌNH BÁN KHỐNG HỢP LỆ:
       - Mô hình A (RSI Rollover - ETH): Giá nằm dưới EMA200 4H, sóng hồi ngắn hạn suy yếu làm RSI 1H gãy từ vùng cao (>= 52) xuống dưới 50, nến đỏ đóng dưới EMA20.
       - Mô hình B (Bearish Engulfing - BNB): Cấu trúc 4H EMA50 < EMA200, xuất hiện nến đỏ nhấn chìm nuốt chửng nến xanh trước đó kèm volume bán lớn.
       - Mô hình C (Trend Pullback - SOL, XRP, BTC): Xu hướng giảm rõ ràng (Close < EMA50 < EMA200), nến đỏ bị từ chối tại kháng cự EMA20.
    2. TRÁNH SHORT ĐÁY / CAPITULATION: Nếu 1-2 nến gần nhất có râu dưới dài rút chân mạnh (Bullish Hammer) hoặc RSI quá bán cực độ (< 28) -> Chọn ngay 'REJECT' (Điểm < 7) do rủi ro Short Squeeze.
    3. ĐIỀU KIỆN 'APPROVE': Phê duyệt 'APPROVE' (Điểm >= 7.5 - 8.0) khi phe Bán kiểm soát rõ ràng, cấu trúc nến suy yếu, đà giảm tiếp diễn.
        """
    else:
        strat_header = "CHẾ ĐỘ: BẮN TỈA THEO XU HƯỚNG (SNIPER TREND FOLLOWING 4H + 1H PULLBACK)"
        crit_desc = """
    === TIÊU CHÍ THẨM ĐỊNH SNIPER TREND FOLLOWING (KHẮT KHE) ===
    1. LƯU Ý VỀ MỨC CẮT LỖ (SL): Mức Stop Loss 1.8x - 2.0x ATR (của BTC, ETH, BNB) là vùng đệm chống quét râu cá mập (Liquidity Sweep Protection) được thuật toán thiết kế chủ đích để gồng runner TP2 (+4.5x đến +5.0x ATR), KHÔNG PHẢI là điểm vào lệnh xấu hay rủi ro quá xa.
    2. KIỂM TRA RÂU NẾN & BẪY GIÁ: Nếu 1-2 nến gần nhất có râu trên dài từ chối giá (Selling Wick) hoặc mô hình Shooting Star / Bearish Engulfing -> Chọn ngay 'REJECT' (Điểm < 7).
    3. KIỂM TRA ĐÀ TĂNG: Nếu giá đã tăng dốc đứng liên tục 4-5 nến xanh mà không có nhịp nghỉ (Overextended / Đu đỉnh) -> Chọn ngay 'REJECT' (Điểm < 7).
    4. ĐIỀU KIỆN 'APPROVE': Chỉ phê duyệt 'APPROVE' (Điểm >= 7.5 - 8.0) khi cấu trúc nến tăng khỏe, tích lũy nén chặt, có lực đẩy dòng tiền rõ ràng.
        """

    prompt = f"""
    Bạn là một Chuyên gia Quản trị Rủi ro Quỹ Định Lượng (Quant Portfolio Risk Manager).
    Hệ thống vừa phát hiện một điểm vào lệnh {signal_action} trên sàn **{ex_upper}** cho cặp `{symbol}`.
    {strat_header}
    Mục tiêu tối thượng: THÀ BỎ LỠ CƠ HỘI CHỨ TUYỆT ĐỐI KHÔNG VÀO LỆNH XẤU / RỦI RO CAO.

    === THÔNG SỐ KỸ THUẬT VỪA KÍCH HOẠT TRÊN SÀN {ex_upper} ===
    • Sàn giao dịch: {ex_upper}
    • Cặp giao dịch: {symbol}
    • Giá vào lệnh (Entry): ${entry_price:.2f}
{strat_detail_info}{sl_info}{tp_info}{atr_info}    • Chỉ số RSI (1H): {rsi:.1f}
    • Chỉ số ADX (1H - Độ mạnh xu hướng): {adx:.1f}
    • Khối lượng nến tín hiệu: Gấp {vol_ratio:.2f} lần trung bình 20 phiên.

    === DIỄN BIẾN 5 CÂY NẾN 1H GẦN NHẤT (Mở - Đỉnh - Đáy - Đóng) ===
    {candles_summary}

    {crit_desc}
    """

    models_to_try = [
        getattr(config, 'GEMINI_PRIMARY_MODEL', 'gemini-3.5-flash-lite'),
        getattr(config, 'GEMINI_FALLBACK_MODEL', 'gemini-3.6-flash')
    ]

    last_error_str = ""
    for model_name in models_to_try:
        try:
            response = _client.models.generate_content(
                model=model_name,
                contents=prompt,
                config=types.GenerateContentConfig(
                    response_mime_type="application/json",
                    response_schema=GeminiAuditResult,
                    temperature=0.2,
                ),
            )
            raw_text = str(response.text)
            del response  # Giải phóng response payload lập tức
            return GeminiAuditResult.model_validate_json(raw_text)
        except Exception as e:
            # Ngắt tham chiếu traceback để tránh giữ frame bộ nhớ trong closure
            last_error_str = str(e)
            e = None
            print(f"⚠️ [Auditor] Model {model_name} gặp sự cố cho {symbol}: {last_error_str}. Đang chuyển model...")
            time.sleep(1)

    print(f"❌ [Auditor] Không thể gọi bất kỳ Gemini model nào để thẩm định {symbol}: {last_error_str}")
    return None


def audit_runner_position_with_gemini(symbol: str, entry_price: float, current_price: float,
                                      current_pnl_pct: float, ema20_4h: float, rsi_4h: float,
                                      adx_4h: float, candles_summary: str,
                                      exchange_name: str = "binance") -> GeminiRunnerAuditResult:
    """
    Thẩm định vị thế đang gồng lãi Runner (sau khi đã chốt TP1 35%):
    - Đánh giá xem có nên chốt lời sớm ngay đỉnh (TAKE_PROFIT_NOW) do cá mập xả / phân kỳ,
      hay tiếp tục gồng theo đường EMA20 (HOLD_RUNNER).
    """
    ex_upper = (exchange_name or "binance").upper().strip()
    trailing_gain_pct = (ema20_4h - entry_price) / entry_price * 100.0 if entry_price > 0 else 0.0

    prompt = f"""
    Bạn là một Chuyên gia Quản trị Rủi ro Quỹ Định Lượng (Quant Risk Manager).
    Hệ thống đang nắm giữ một vị thế MUA (LONG RUNNER 65%) đang có LÃI LỚN trên sàn **{ex_upper}** cho cặp `{symbol}`.
    Vị thế này đã chốt lời 35% tại TP1 và rủi ro hiện tại = 0%. Stop Loss cơ học đang dời lên bám theo đường EMA20 khung 4H.

    Nhiệm vụ của bạn: Đánh giá xem lực mua còn đủ khỏe để tiếp tục gồng (HOLD_RUNNER) hay đã xuất hiện dấu hiệu cá mập xả hàng / tạo đỉnh để kích hoạt CHỐT LỜI SỚM NGAY LẬP TỨC (TAKE_PROFIT_NOW).

    === THÔNG TIN VỊ THẾ HIỆN TẠI TRÊN {ex_upper} ===
    • Cặp giao dịch: {symbol}
    • Giá vào lệnh (Entry): ${entry_price:.4f}
    • Giá thị trường hiện tại: ${current_price:.4f} (Đang lãi: {current_pnl_pct:+.2f}%)
    • Đường Trailing Stop EMA20 (4H): ${ema20_4h:.4f} (Mức lãi bảo hiểm nếu rơi về EMA20: {trailing_gain_pct:+.2f}%)
    • RSI khung 4H: {rsi_4h:.1f}
    • ADX khung 4H (Độ mạnh xu hướng): {adx_4h:.1f}

    === DIỄN BIẾN 5 CÂY NẾN 4H GẦN NHẤT ===
    {candles_summary}

    === TIÊU CHÍ RA QUYẾT ĐỊNH ===
    1. 'TAKE_PROFIT_NOW' (Điểm >= 8): Khi phát hiện nến Shooting Star râu trên rất dài ở đỉnh, phân kỳ âm RSI (giá tạo đỉnh mới nhưng RSI tụt), hoặc nến đỏ xả mạnh với Volume cá mập đột biến. Chốt ngay giá hiện tại để bảo toàn tối đa lợi nhuận thay vì chờ giá rơi về EMA20.
    2. 'HOLD_RUNNER' (Điểm >= 8): Khi cấu trúc nến tăng vẫn khỏe, chưa có dấu hiệu xả hàng, các nhịp chỉnh chỉ là nến nhỏ rút chân đỡ giá tốt (Healthy Pullback). Tiếp tục để giá chạy bám theo EMA20.
    """

    models_to_try = [
        getattr(config, 'GEMINI_PRIMARY_MODEL', 'gemini-3.5-flash-lite'),
        getattr(config, 'GEMINI_FALLBACK_MODEL', 'gemini-3.6-flash')
    ]

    last_error_str = ""
    for model_name in models_to_try:
        try:
            response = _client.models.generate_content(
                model=model_name,
                contents=prompt,
                config=types.GenerateContentConfig(
                    response_mime_type="application/json",
                    response_schema=GeminiRunnerAuditResult,
                    temperature=0.2,
                ),
            )
            raw_text = str(response.text)
            del response
            return GeminiRunnerAuditResult.model_validate_json(raw_text)
        except Exception as e:
            last_error_str = str(e)
            e = None
            print(f"⚠️ [Runner Auditor] Model {model_name} gặp sự cố cho {symbol}: {last_error_str}. Đang chuyển model...")
            time.sleep(1)

    print(f"❌ [Runner Auditor] Không thể gọi Gemini để thẩm định Runner {symbol}: {last_error_str}")
    return None