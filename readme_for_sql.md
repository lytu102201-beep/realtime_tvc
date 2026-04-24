# Mở Mixed Mode để có thể dùng SQL với username và password
Chuôt phải vào hình DB kết nối => Properties => Security
=> Chọn SQL Server and Window Authentication


# Hướng dẫn MSSQL với Sequelize với tedious

Kiểm tra SQL Server Browser service

Dùng instance name thay vì port, phải bật dịch vụ này:

Mở Services.msc

Tìm SQL Server Browser

Nhấn chuột phải → Properties → Startup type → Automatic

Nhấn Start

→ Có thể dùng "localhost\\MSSQLSERVER01" mà không cần port.



# Tạo tài khoản SQL riêng

CREATE LOGIN trading_user WITH PASSWORD = 'Huy@123456';
USE TradingDB;
CREATE USER trading_user FOR LOGIN trading_user;
ALTER ROLE db_owner ADD MEMBER trading_user;

# Login SSMS từ máy LAN
- Vào TCP ở SQL Server Manager để chỉnh port 50123
- Sau đó vào Services của window để khởi động lại hoặc ở SQL Server Manager chỗ SQL Server Service 
khởi động lại 2 cái SQL Server Browser và SQL Server
- Vào cmd gõ wf.msc hoặc mở Window Defender Firewall vào Inbound Rule => New Rule chọn mở cổng port và điền 50123
