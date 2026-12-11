// Chương 1 (bản 2 mục, khoảng 3 trang). Nguồn số liệu CSV: đo trực tiếp thư mục data/ ngày 10/12/2026.
module.exports = [
["h1", "Chương 1. Bài toán và mục tiêu"],

["h2", "1.1. Bối cảnh, hiện trạng và hạn chế"],
["h3", "1.1.1. Bối cảnh doanh nghiệp"],
["p", "Xóm Retail (Global Retail Holdings) là chuỗi bán lẻ đa quốc gia kinh doanh hàng tiêu dùng như máy tính, điện thoại di động, đồ gia dụng, thiết bị âm thanh, TV và video, trò chơi và đồ chơi, máy ảnh và máy quay, qua mạng lưới cửa hàng vật lý kết hợp kênh bán trực tuyến. Theo thông tin giới thiệu, doanh nghiệp có hàng trăm cửa hàng tại hơn 20 quốc gia, doanh thu khoảng 1,2 tỷ USD mỗi năm, hơn 1,5 triệu khách hàng hoạt động và hơn 2.500 SKU thuộc 8 ngành hàng chính."],
["p", "Doanh nghiệp mua hàng tập trung và vận hành phân tán: trụ sở Merchandising tại Mỹ quyết định danh mục, giá niêm yết và giá nhập; các đơn vị khu vực quản lý cửa hàng, nhân sự và logistics; bộ phận CRM quản lý hồ sơ khách hàng. Yêu cầu phân tích đến theo từng đợt (ad-hoc) từ năm đầu mối là Head of Merchandising, VP Store Ops, Head of CRM, Head of Finance và COO, với mức độ từ một chỉ số đơn lẻ đến phân tích nhiều chiều về doanh thu, biên lợi nhuận, hiệu quả cửa hàng, giao nhận và hành vi mua lặp lại của khách hàng."],

["h3", "1.1.2. Hiện trạng dữ liệu"],
["p", "Dữ liệu bán hàng nằm ở hai nguồn độc lập. Nguồn thứ nhất là hệ giao dịch Oracle Database 21c Express Edition, schema LAKEHOUSE, gồm bốn bảng SALES, CUSTOMERS, STORES và PRODUCTS; mỗi bảng có cột thời điểm cập nhật updated_at và cờ xóa mềm is_deleted. Nguồn thứ hai là các tệp CSV cho bốn nhóm dữ liệu tương ứng, mỗi tệp chứa dữ liệu xuất của một ngày. Hai nguồn dùng dải mã trùng nhau nhưng không có khóa định danh chung, danh mục sản phẩm khác nhau (Oracle có 8 ngành hàng và 32 ngành hàng con, CSV có 7 ngành hàng và 15 ngành hàng con) và kỳ dữ liệu khác nhau. Dữ liệu trải trên 8 quốc gia: Mỹ, Canada, Anh, Đức, Pháp, Ý, Hà Lan, Úc, cùng kênh Online. Bảng 1.1 tóm tắt quy mô tập dữ liệu dự án; đây là quy mô dữ liệu được cung cấp, không phải quy mô toàn doanh nghiệp."],
["table", { caption: "Bảng 1.1. Quy mô dữ liệu nguồn", widths: [34, 33, 33], rows: [
  ["Chỉ tiêu", "Oracle", "CSV"],
  ["Dòng bán", "499.998 (1)", "500.002 (20 tệp ngày)"],
  ["Đơn hàng", "[CẦN BỔ SUNG MINH CHỨNG]", "195.310"],
  ["Dòng bán qua kênh Online", "[CẦN BỔ SUNG MINH CHỨNG]", "39.795"],
  ["Khách hàng", "48.230 dòng (2)", "50.000"],
  ["Cửa hàng (gồm Online)", "523", "300"],
  ["Sản phẩm (SKU)", "25.731 dòng (2)", "20.000"],
  ["Kỳ dữ liệu bán hàng (ngày đặt hàng)", "[CẦN BỔ SUNG MINH CHỨNG]", "02/11/2026 – 23/11/2026"],
], note: "(1) Số liệu Oracle ghi nhận ngày 09/12/2026, đã gồm dữ liệu sinh thêm để kiểm thử khả năng xử lý. (2) Oracle lưu nhiều dòng cho một mã khi mã đó thay đổi, nên số dòng có thể lớn hơn số khách hàng hoặc số SKU thực tế. Số liệu CSV đo trực tiếp trên các tệp nguồn ngày 10/12/2026." }],

["h3", "1.1.3. Hạn chế hiện tại"],
["p", "Việc dữ liệu phân tán ở hai nguồn, không lưu lịch sử và không có cơ chế kiểm soát xuyên suốt dẫn tới năm hạn chế trong Bảng 1.2."],
["table", { caption: "Bảng 1.2. Hạn chế hiện tại", widths: [8, 27, 65], rows: [
  ["Mã", "Hạn chế", "Nguyên nhân và ảnh hưởng"],
  ["KN1", "Chưa có bức tranh kinh doanh chung", "Hai nguồn khác kỳ dữ liệu, danh mục và dải mã; mỗi yêu cầu phân tích phải tổng hợp thủ công từ đầu, kết quả khó lặp lại và khó tái sử dụng cho yêu cầu sau."],
  ["KN2", "Doanh thu và lợi nhuận chưa nhất quán", "Dòng bán không lưu giá tại thời điểm bán, nguồn chỉ giữ giá hiện hành nên tính lại kỳ cũ cho kết quả khác; cách tính doanh thu, giá vốn và số đơn chưa thống nhất giữa các bộ phận."],
  ["KN3", "Không biết dữ liệu mới đến đâu", "Chưa có quy trình nạp định kỳ, nhật ký và thông báo; người dùng không biết dữ liệu cập nhật đến thời điểm nào và lần nạp gần nhất có lỗi hay không."],
  ["KN4", "Chất lượng dữ liệu chưa được kiểm soát", "Có giá trị thiếu, giá trị ngoài miền hợp lệ, dòng trùng và dòng bán tham chiếu tới mã không tồn tại; không có đối soát và truy vết nên khó giải thích sai lệch số liệu."],
  ["KN5", "Rủi ro với dữ liệu cá nhân", "Hồ sơ khách hàng có họ tên, ngày sinh và địa chỉ; dữ liệu được truy cập bằng tài khoản dùng chung, không kiểm soát được ai đọc dữ liệu nào."],
]}],

["h2", "1.2. Mục tiêu, phạm vi và yêu cầu nghiệp vụ"],
["h3", "1.2.1. Mục tiêu"],
["p", "Dự án xây dựng một Mini Data Lakehouse chạy trên một máy để khắc phục các hạn chế trên, với ba mục tiêu:"],
["ul", [
  "**Tập trung dữ liệu** (KN1): đưa bốn nhóm dữ liệu của Oracle và CSV về một nền tảng chung, cập nhật theo lô hằng ngày, giữ nguồn gốc và lịch sử thay đổi của từng dòng.",
  "**Thống nhất số liệu bán hàng** (KN1, KN2): cung cấp một mô hình dữ liệu phân tích ở cấp dòng bán với cách tính doanh thu, giá vốn, lợi nhuận và số đơn thống nhất, để người dùng tự truy vấn bằng SQL.",
  "**Vận hành tin cậy và có kiểm soát** (KN3, KN4, KN5): tự động điều phối, kiểm tra chất lượng, cách ly dữ liệu lỗi, đối soát, ghi nhật ký, thông báo kết quả và kiểm soát truy cập.",
]],

["h3", "1.2.2. Yêu cầu nghiệp vụ"],
["p", "Từ nhu cầu của các đầu mối nghiệp vụ, dự án xác định bảy yêu cầu trong Bảng 1.3. Chương 2 chuyển các yêu cầu này thành yêu cầu kỹ thuật đối với nền tảng."],
["table", { caption: "Bảng 1.3. Yêu cầu nghiệp vụ", widths: [8, 70, 22], rows: [
  ["Mã", "Yêu cầu", "Người dùng chính"],
  ["YN1", "Doanh thu, giá vốn, lợi nhuận gộp tính theo giá có hiệu lực tại ngày đặt hàng; số liệu kỳ đã qua không đổi khi giá thay đổi về sau", "Merchandising, Finance"],
  ["YN2", "Phân tích theo thời gian (ngày, tháng, quý, năm), ngành hàng, SKU, cửa hàng, quốc gia và kênh bán", "Tất cả"],
  ["YN3", "Theo dõi hiệu quả cửa hàng theo quy mô diện tích và tình trạng giao nhận của đơn trực tuyến", "Store Ops, COO"],
  ["YN4", "Phân nhóm khách hàng theo độ tuổi và theo hành vi mua: chưa mua, mua một lần, mua lặp lại, nhóm doanh thu cao nhất (VIP)", "CRM"],
  ["YN5", "Giữ lịch sử thay đổi của khách hàng, cửa hàng và sản phẩm", "CRM, Merchandising"],
  ["YN6", "Dữ liệu cập nhật hằng ngày; biết được dữ liệu mới đến thời điểm nào và lần nạp có lỗi hay không", "Tất cả"],
  ["YN7", "Tự truy vấn bằng SQL qua giao diện web, lưu truy vấn và xuất kết quả CSV; mọi truy cập phải xác thực, chỉ được đọc", "Các bộ phận, nhóm dữ liệu"],
]}],

["h3", "1.2.3. Phạm vi và giới hạn"],
["ul", [
  "**Trong phạm vi:** bốn bảng Oracle và bốn nhóm tệp CSV tương ứng; xử lý theo lô hằng ngày; truy vấn qua Superset SQL Lab; điều phối tự động, ghi nhật ký, kiểm tra chất lượng và thông báo kết quả qua email.",
  "**Ngoài phạm vi:** xử lý thời gian thực và thu thập thay đổi theo log (CDC); hợp nhất danh tính khách hàng giữa hai nguồn khi chưa có khóa định danh chung; dashboard nghiệp vụ cho người dùng cuối; triển khai nhiều máy và tính sẵn sàng cao.",
  "**Giới hạn:** hệ thống chạy trong môi trường lab trên một máy với tài nguyên hạn chế; số liệu phản ánh tập dữ liệu dự án, không đại diện cho toàn bộ hoạt động của doanh nghiệp.",
]],
];
