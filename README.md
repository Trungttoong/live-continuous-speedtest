# Live Continuous Speedtest

🌐 **Dùng trực tiếp trên web (không cần cài đặt):** https://trungttoong.github.io/live-continuous-speedtest/

Giao diện web **Speedtest nền tối có đồng hồ kim đo trực tiếp** (lấy cảm hứng từ Ookla Speedtest), chạy ngay trên trình duyệt (GitHub Pages) hoặc chạy local bằng **Python tiêu chuẩn (không cần cài thư viện ngoài)**.

## Tính năng
- **Đồng hồ kim đo trực tiếp (realtime SSE)** theo tốc độ tải thực tế khi đang đo Download (xanh cyan) và Upload (tím).
- **Đo liên tục không nghỉ (`0s`)** hoặc tùy chọn chu kỳ nghỉ (`5s`, `15s`, `30s`, `60s`, `5 phút`).
- **Đo riêng lẻ hoặc cả hai**: Nút bấm trực tiếp **↓ Đo Download**, **↑ Đo Upload**, **⚡ Đo cả hai**, và chọn chế độ lặp tự động.
- **Đổi đơn vị linh hoạt**: Hỗ trợ **MB/s** (mặc định, khớp với tốc độ tải trình duyệt) và **Mbps**.
- **Đo 3 loại Ping**: Idle Ping (`⚡`), Download Loaded Ping (`↓`), Upload Loaded Ping (`↑`).
- **Tự nhận diện ISP, IP & Server Cloudflare** gần nhất.
- **Tự lưu lịch sử đo** vào file `speedtest_log.csv` kèm thống kê tốc độ trung bình.

## Cách chạy

### Yêu cầu
- Python 3.10 trở lên (không cần `pip install`).

### Trên Windows (1-click)
Nhấn đúp vào file `start_speedtest.bat` — trình duyệt sẽ tự mở tại `http://localhost:8765`.

### Qua Terminal / PowerShell
```bash
python speedtest_ui_server.py
```
Sau đó mở trình duyệt và truy cập: **http://localhost:8765**
