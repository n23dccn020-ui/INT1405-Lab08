# BÀI TẬP 08 – DISTRIBUTED GOSSIP & QUORUM KV STORE SIMULATOR

## 1. Thông tin chung

| Mục | Thông tin |
|---|---|
| Trường | Học viện Công nghệ Bưu chính Viễn thông – Phân viện Thành phố Hồ Chí Minh |
| Khoa | Công nghệ Thông tin 2 |
| Học phần | INT1405 – Hệ thống Phân tán |
| Họ và tên | Đinh Thiên Hiệu |
| Mã sinh viên | N23DCCN020 |
| Email trường | n23dccn020@student.ptithcm.edu.vn |
| Bài học | Lecture 08, slide 36–38 |

## 2. Mô tả bài tập theo Excel và slide

Em mô phỏng một kho key–value có năm bản sao. Ví dụ mở đầu ghi `user1=Bob` vào S1, S2 và S3. Ngay khi Proxy báo thành công, S4 và S5 có thể chưa có key. Bài tập đặt ra hai câu hỏi. Đọc thế nào để lấy được bản mới và làm sao để một bản sao cũ không khôi phục nhầm dữ liệu đã xóa?

| Phần bắt buộc | Trọng số | Cách kiểm chứng |
|---|---:|---|
| Gifford Quorum Voting | 35% | Kiểm tra cấu hình, đọc/ghi trên TCP, chọn version, báo thiếu quorum |
| Anti-Entropy | 30% | Từng Replica chọn ngẫu nhiên một bên khác, Push-Pull và so sánh trước/sau |
| Tombstone | 25% | DELETE, KEY NOT FOUND, hội tụ và phục hồi S5 |
| Tài liệu | 10% | README, sơ đồ, minh chứng và báo cáo PDF |

**Bổ sung** ngoài thuật toán chính gồm lưu số phiên bản đã cấp, kiểm tra lại khi giảm NR, lưu trữ phiên trước reset và tự dừng Replica khi Proxy đóng trên Windows.

## 3. Mục tiêu và cơ sở lý thuyết

### Gifford Quorum Voting

Mỗi Replica có một phiếu, `N = 5`. NR và NW là các số nguyên từ 1 đến 5. Mặc định `(N, NR, NW) = (5, 3, 3)`.

- `NR + NW > N` bảo đảm tập đọc giao với tập ghi trong cùng cấu hình. Với 3 + 3 > 5, ít nhất một bên đọc đã nhận lần ghi thành công gần nhất.
- `2 × NW > N` bảo đảm hai tập ghi có phần tử chung. Tập ghi nhỏ nhất có 3 Replica. Proxy duy nhất tuần tự hóa các thao tác để không cấp hai giá trị khác nhau cùng version.
- READ lấy đủ NR phản hồi hợp lệ. Key chưa tồn tại vẫn là một phản hồi, có thứ tự thấp hơn v1. Nếu hai bên giữ v1 và một bên giữ v2 thì chọn v2, dù v1 chiếm đa số.
- Trước WRITE và DELETE, Proxy dò NW bản, lấy số lớn nhất giữa các version nhận được và số đã cấp cho key rồi cộng 1. Chỉ ACK khớp bản ghi mới được tính. Nếu một bên lỗi, Proxy thử ID khác, mỗi ID chỉ tính một lần.
- Khi đổi cấu hình, NR mới có thể không giao tập ghi cũ. Nếu NR dưới 3 và bản mới nhất đọc được thấp hơn số đã cấp, Proxy kiểm tra lại với 3 phản hồi. Nếu chưa đủ, thao tác báo lỗi thay vì trả dữ liệu cũ.

### Gossip và Death Certificate

Mỗi key ánh xạ tới `{value, version_number, is_tombstone}`. Ví dụ sau DELETE là `{"value": null, "version_number": 2, "is_tombstone": true}`. Bản ghi này giữ bằng chứng xóa. Khi S5 gửi Bob v1 cho S3 đang có dấu xóa v2, S3 giữ v2 rồi trả về cho S5. Cả hai kết thúc với v2. Chỉ lần WRITE mới với version cao hơn mới tạo lại key.

Mỗi luồng Gossip chờ 2 giây giữa các lượt, chọn ngẫu nhiên một trong bốn Replica khác và gửi toàn bộ bản đồ. Bên nhận hợp nhất theo từng key rồi trả snapshot sau hợp nhất. Bên gửi so với **dữ liệu hiện tại** khi nhận phản hồi để không ghi đè một WRITE mới diễn ra trong lúc chờ mạng. Không giữ khóa khi chờ TCP. Nếu một phía mất kết nối, luồng tiếp tục ở lượt sau.

## 4. Kiến trúc và luồng xử lý

### Sáu tiến trình

```mermaid
flowchart TB
    P["Client Proxy · Terminal"] -->|TCP JSON| A["S1"]
    P --> B["S2"]
    P --> C["S3"]
    P --> D["S4"]
    P --> E["S5"]
    A <-.-> D
    B <-.-> E
    C <-.-> A
    D <-.-> B
    E <-.-> C
```

Đường liền là yêu cầu của Proxy. Đường đứt minh họa một số cặp Gossip có thể xuất hiện, không phải cấu trúc liên kết cố định. Mỗi server có bộ nhớ và snapshot JSON riêng. Proxy dùng STATUS để quan sát, không chuyển tiếp dữ liệu đồng bộ.

### WRITE và DELETE

```mermaid
sequenceDiagram
    participant P as Client Proxy
    participant R as Các Replica
    P->>R: GET để dò version
    R-->>P: Bản ghi hoặc MISSING
    alt Thiếu NW
        P->>P: Báo lỗi trước khi ghi
    else Đủ NW
        P->>P: Cấp version tiếp theo cho key
        P->>R: PUT giá trị hoặc Tombstone
        R->>R: So version và lưu snapshot
        R-->>P: ACK kèm bản ghi
        P->>P: Chỉ thành công khi đủ NW ACK hợp lệ
    end
```

### READ

```mermaid
flowchart TD
    A["GET từng Replica"] --> B{"Đủ NR phản hồi?"}
    B -->|Không còn bên thay thế| C["Lỗi thiếu quorum"]
    B -->|Có| D["Chọn version cao nhất"]
    D --> E{"Cần kiểm tra khi giảm NR?"}
    E -->|Có| F["Đọc lại với ba Replica hoặc báo lỗi"]
    F -->|Đủ| G{"Thiếu key hoặc Tombstone?"}
    E -->|Không| G
    G -->|Có| H["KEY NOT FOUND"]
    G -->|Không| I["Trả value và version"]
```

### Push-Pull sau Recovery

```mermaid
sequenceDiagram
    participant S5 as S5 vừa khởi động lại
    participant S3 as S3 đang giữ Tombstone
    S5->>S5: Nạp Bob v1 từ snapshot
    S5->>S3: PUSH Bob v1
    S3->>S3: Giữ Tombstone v2
    S3-->>S5: PULL trả Tombstone v2
    S5->>S5: Thay v1 bằng v2 và lưu snapshot
```

## 5. Công nghệ sử dụng

Python 3.10+ trên Windows, chỉ dùng thư viện chuẩn. `socketserver` phục vụ TCP trên 127.0.0.1 với cổng cấp động. Mỗi frame có 4 byte độ dài theo thứ tự mạng rồi đến JSON UTF-8, giới hạn 4 MiB. Mã phiên, mã yêu cầu và ID server giúp phát hiện phản hồi không khớp. `threading.RLock` bảo vệ cập nhật, `subprocess` chạy và dừng tiến trình. Snapshot được ghi ra tệp tạm, đồng bộ xuống đĩa rồi thay thế bằng `os.replace`.

## 6. Cấu trúc thư mục

| Tệp hoặc thư mục | Vai trò |
|---|---|
| [main.py](main.py), [start.bat](start.bat) | Menu và khởi động Windows |
| [proxy.py](proxy.py) | Quorum, version, WRITE, READ và DELETE |
| [cluster.py](cluster.py) | Quản lý tiến trình, Crash và Recovery |
| [replica.py](replica.py) | TCP server, snapshot và Gossip Thread |
| [protocol.py](protocol.py) | Đóng khung JSON và kiểm tra dữ liệu |
| [scenarios.py](scenarios.py) | Chạy và đối chiếu tám kịch bản |
| [tests/test_store.py](tests/test_store.py) | Kiểm thử đơn vị và tích hợp |
| [screenshots/](screenshots/), [traces/](traces/) | Ảnh Terminal và trace thực tế |
| [Design-Report.pdf](Design-Report.pdf) | Báo cáo thiết kế |
| [.gitignore](.gitignore) | Loại trừ dữ liệu chạy, cache và tệp tạm |

## 7. Hướng dẫn cài đặt

Cài Python 3.10 trở lên và bật Python Launcher hoặc thêm Python vào PATH. Giải nén đầy đủ dự án vào thư mục có quyền ghi. Mở PowerShell tại đó và kiểm tra `py -3 --version`. Nếu không có Launcher, dùng `python` thay cho `py -3`. Không cần cài gói qua pip.

## 8. Hướng dẫn chạy chương trình

Nhấp đúp `start.bat` hoặc chạy `.\start.bat`. Một cửa sổ Proxy điều khiển năm cửa sổ Replica. Kiểm tra sáu PID bằng mục 5.

| Mục | Cách dùng |
|---|---|
| 1 | Nhập NR rồi NW. Cấu hình sai sẽ bị từ chối, cấu hình trước giữ nguyên |
| 2, 3, 4 | WRITE nhập key và value. READ, DELETE chỉ nhập key |
| 5, 6 | Xem PID, cổng, dữ liệu và version. OFFLINE là không kết nối được, MISSING là chưa có dữ liệu |
| 7 | Xem 20 dòng Gossip gần nhất. Lịch sử đầy đủ nằm trong `runtime/manual/S1.log` đến `S5.log` |
| 8, 9 | Nhập ID 1–5 để dừng tiến trình hoặc khởi động lại từ snapshot cùng ID |
| 10 | Nhập 1–8 để chạy riêng hoặc 0 để chạy tất cả trên nhóm thử nghiệm riêng |
| 11 | Gõ chính xác `RESET` để dừng nhóm, chuyển phiên cũ vào `runtime/archive-...` và tạo phiên mới |
| 0 | Dừng các Replica và thoát Proxy. Phiên sau đọc lại snapshot, NR và NW trở về 3 |

**Thử thủ công.** Ghi `user1=Bob`, chờ mục 6 hiển thị đủ 5 bản, dừng S5 rồi DELETE. Mở lại S5, đọc key và xem lịch sử Gossip. Ghi lại `user1=An` để quan sát v3 trên phiên ban đầu trống. Gossip có thể cập nhật S5 trước khi kịp xem v1, nên dùng kịch bản 7 nếu cần quan sát đúng thời điểm.

**Chạy tự động.** Dùng `py -3 -X utf8 scenarios.py 0` hoặc thay 0 bằng một số từ 1 đến 8. Mỗi lượt tạo `runtime/demo-<UUID>/<kịch-bản>/` riêng, có `trace.txt` và snapshot. Bản minh chứng trong `traces/` không bị ghi đè. Khi chạy từ menu, nhóm thủ công vẫn còn hoạt động và dùng cổng riêng.

## 9. Tám kịch bản thực nghiệm

Trong phiên tự động, cả năm thread được tạo lúc khởi động nhưng chờ tín hiệu bật Gossip. Nhờ đó có thể quan sát dữ liệu stale trước khi hội tụ. Các lượt 4, 6 và 7 bật Gossip sau khi kiểm tra trạng thái ban đầu. Việc chọn đối tác vẫn ngẫu nhiên. Proxy chỉ thăm dò STATUS trong tối đa 40 giây để xác nhận đủ năm bản. Các lượt 5–7 ghi Bob với NW=5 để tạo đủ năm bản v1 rồi chuyển về NW=3 trước DELETE.

| Kịch bản | Kết quả quan sát | Trace |
|---|---|---|
| 1 | S1–S3 có Bob v1, S4 và S5 MISSING | [01-write](traces/01-write.txt) |
| 2 | S1 và S2 trả Bob v1, S3 trả Alice v2. READ chọn Alice | [02-read](traces/02-read.txt) |
| 3 | Từ chối (2,3), (4,2), (0,5), (6,3), giữ (3,3) | [03-invalid](traces/03-invalid.txt) |
| 4 | 5/5 có Bob v1 sau 1,88 giây | [04-gossip](traces/04-gossip.txt) |
| 5 | Tombstone v2 ở S1–S3, đọc cùng hai bản v1 trả KEY NOT FOUND | [05-delete](traces/05-delete.txt) |
| 6 | 5/5 có Tombstone v2 sau 0,92 giây | [06-tombstone](traces/06-tombstone.txt) |
| 7 | S5 đổi PID từ 23300 sang 19324, nạp Bob v1. Hội tụ 5/5 sau 1,38 giây | [07-recovery](traces/07-recovery.txt) |
| 8 | S3–S5 dừng, READ và WRITE đều báo thiếu quorum 2/3 | [08-quorum](traces/08-quorum.txt) |

Thời gian tính từ lúc bật Gossip đến lần quan sát đủ 5 bản giống nhau. Đồng hồ của từng thread đã chạy từ lúc khởi động nên lượt đầu sau khi bật có thể đến sớm hơn 2 giây. Các số trên chỉ mô tả một lần chạy.

## 10. Kết quả và ảnh minh chứng

**8/8 kịch bản đạt.** Hai thao tác thất bại trong lượt 8 là kết quả mong đợi. Ảnh đầu và cuối chụp phiên chạy bằng start.bat trên bản sao sạch. Các ảnh khác chụp Console Windows khi hiển thị trace và kết quả kiểm thử đã ghi.

**Hình 1. Menu và sáu PID của phiên thủ công**

![Menu và sáu PID của phiên thủ công](screenshots/00-menu.png)

**Hình 2. WRITE vào S1–S3, S4 và S5 chưa có key**

![WRITE vào S1–S3, S4 và S5 chưa có key](screenshots/01-write.png)

**Hình 3. READ chọn Alice v2 giữa hai Bob v1**

![READ chọn Alice v2 giữa hai Bob v1](screenshots/02-read.png)

**Hình 4. Từ chối cấu hình sai**

![Từ chối cấu hình sai](screenshots/03-invalid.png)

**Hình 5. Gossip lan truyền Bob v1**

![Gossip lan truyền Bob v1](screenshots/04-gossip.png)

**Hình 6. DELETE tạo Tombstone v2**

![DELETE tạo Tombstone v2](screenshots/05-delete.png)

**Hình 7. Gossip đưa Tombstone đến cả năm Replica**

![Gossip đưa Tombstone đến cả năm Replica](screenshots/06-tombstone.png)

**Hình 8. S5 phục hồi từ Bob v1 và nhận Tombstone v2**

![S5 phục hồi từ Bob v1 và nhận Tombstone v2](screenshots/07-recovery.png)

**Hình 9. READ và WRITE khi chỉ còn hai Replica**

![READ và WRITE khi chỉ còn hai Replica](screenshots/08-quorum.png)

**Hình 10. Kết quả kiểm thử**

![Kết quả kiểm thử](screenshots/09-tests.png)

**Hình 11. Ghi lại sau DELETE và đọc v3**

![Ghi lại sau DELETE và đọc v3](screenshots/10-rewrite.png)

## 11. Kiểm thử và xử lý ngoại lệ

Chạy `py -3 -X utf8 -m unittest discover -s tests -v` tại thư mục dự án. Kết quả trên Python 3.11 là **24/24 đạt**. TC11–24 dùng các tiến trình thật, cổng động và thư mục tạm.

| Mã | Ca kiểm thử | Điều kiện đạt |
|---|---|---|
| TC01 | Cấu hình hợp lệ | Nhận (3,3), (1,5), (5,3), (2,4) |
| TC02 | Biên quorum | Từ chối tổng bằng N và NW thiểu số |
| TC03 | Bản ghi lỗi | Từ chối kiểu sai, version âm và tombstone còn giá trị |
| TC04 | Key lỗi | Từ chối key rỗng, quá dài hoặc sai kiểu |
| TC05 | Merge từng key | Bảo toàn key riêng ở hai bên |
| TC06 | Bản cũ sau DELETE | Giữ Death Certificate khi nhận v1 |
| TC07 | Cùng version khác value | Từ chối xung đột |
| TC08 | TCP phân mảnh | Nhận đủ Unicode và phát hiện EOF |
| TC09 | Kích thước frame | Chặn header quá lớn |
| TC10 | Timeout | Không chờ vô hạn trên socket không phản hồi |
| TC11 | Sáu tiến trình | PID khác nhau |
| TC12 | Socket và phiên | Từ chối phiên khác, lệnh lạ và PUT lỗi |
| TC13 | Ghi mặc định | Đúng ba ACK, S4 và S5 stale |
| TC14 | Đọc khác version | Chọn v2 giữa hai v1 |
| TC15 | Xóa và ghi lại | Tombstone v2 che v1, cho phép v3 |
| TC16 | Version theo key | Hai key độc lập, giữ số sau mở lại Proxy |
| TC17 | NW khác NR | NW=5 thì NR=1 vẫn đọc được |
| TC18 | Fallback | S1 chết, ghi đủ trên S2–S4 |
| TC19 | Thiếu quorum | Đọc và ghi đều thất bại, không ghi khi dò thiếu |
| TC20 | Ghi đồng thời | Không trùng version |
| TC21 | Khởi động lại | PID thay đổi, snapshot còn tombstone |
| TC22 | Gossip hai chiều | Mỗi bên nhận key của bên kia |
| TC23 | Offline và Tombstone | S5 cũ phục hồi, đủ 5 tombstone, không hồi sinh |
| TC24 | Đổi cấu hình sau DELETE | Giảm NR xuống 1, bản v1 ở S5 vẫn bị che bởi Tombstone v2 |

- Mỗi thao tác socket phía gọi có timeout 1 giây. Khi không đủ phản hồi, dùng mục 5 để kiểm tra và mục 9 để phục hồi Replica đã dừng.
- Key dài 1–100 ký tự, value dài 1–1000 ký tự, phải in được và không toàn khoảng trắng. Hai bản cùng version khác nội dung bị từ chối.
- Nếu đã gửi PUT rồi mất ACK, có thể một số bản đã thay đổi. Quorum không bảo đảm rollback. Dò lại dữ liệu trước khi quyết định ghi tiếp. Số phiên bản đã cấp không được dùng lại.
- Snapshot cục bộ phục vụ mô phỏng sự cố tiến trình, không bảo vệ khi mất đĩa. Không sửa `runtime/` lúc hệ thống đang chạy. Nếu một phiên khác đang giữ khóa, đóng phiên đó bằng mục 0.

## 12. Báo cáo thiết kế và giới hạn

[Design-Report.pdf](Design-Report.pdf) phân tích giao của các tập phiếu, trao đổi Push-Pull và lý do giữ Death Certificate. Tăng NW làm ghi khó thành công hơn khi nhiều bên offline nhưng cho phép giảm NR. Gossip chỉ hội tụ khi mạng đủ ổn định, các bên tiếp tục trao đổi và ghi mới lắng xuống. Gửi cả bản đồ và giữ Tombstone vô thời hạn làm tăng lưu lượng và dung lượng. Mô hình dành cho dữ liệu nhỏ trên một máy tin cậy với một Proxy duy nhất.
