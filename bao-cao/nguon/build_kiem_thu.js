// Sinh biên bản kiểm thử hạ tầng (Word) từ kết quả của infrastructure/scripts/kiem_thu_ha_tang.ps1.
// Chạy (từ thư mục gốc repo):
//   node bao-cao/nguon/build_kiem_thu.js <ket-qua-*.json> <file .docx ra> [nhan-xet.json]
// nhan-xet.json (không bắt buộc): { "nhan_xet": ["..."], "rui_ro": [["Rủi ro", "Bằng chứng", "Đề xuất"], ...] }
// Cùng font, khổ giấy, lề với build_report.js (Times New Roman 13, A4, lề trái 3 cm).
const fs = require("fs");
const {
  Document, Packer, Paragraph, TextRun, Table, TableRow, TableCell, WidthType, ShadingType,
  AlignmentType, HeadingLevel, LevelFormat, BorderStyle, VerticalAlign, Footer, PageNumber, TableLayoutType,
} = require("docx");

const [FILE_KQ, OUT, FILE_NX] = process.argv.slice(2);
if (!FILE_KQ || !OUT) {
  console.error("Cach dung: node build_kiem_thu.js <ket-qua.json> <ra.docx> [nhan-xet.json]");
  process.exit(1);
}
// File JSON do PowerShell ghi có thể có BOM -> bỏ trước khi parse
const docJson = (p) => JSON.parse(fs.readFileSync(p, "utf8").replace(/^﻿/, ""));
const KQ = docJson(FILE_KQ);
const NX = FILE_NX && fs.existsSync(FILE_NX) ? docJson(FILE_NX) : { nhan_xet: [], rui_ro: [] };

const FONT = "Times New Roman";
const CONTENT_WIDTH = 9071; // A4 21 cm - lề trái 3 cm - lề phải 2 cm, đơn vị DXA

// Kết quả: chữ hiển thị + màu nền ô
const TRANG_THAI = {
  "DAT": { chu: "ĐẠT", nen: "E2EFDA" },
  "KHONG DAT": { chu: "KHÔNG ĐẠT", nen: "F8CBAD" },
  "LOI DO": { chu: "LỖI ĐO", nen: "FFF2CC" },
};

// ---------------------------------------------------------------
// 1. Khối nội dung
// ---------------------------------------------------------------
function runs(text, opts = {}) {
  return String(text).split(/(\*\*[^*]+\*\*)/).filter(Boolean).map((part) =>
    part.startsWith("**")
      ? new TextRun({ text: part.slice(2, -2), bold: true, ...opts })
      : new TextRun({ text: part, ...opts }));
}

const H = { h1: HeadingLevel.HEADING_1, h2: HeadingLevel.HEADING_2, h3: HeadingLevel.HEADING_3 };
const heading = (level, text, pageBreak = false) =>
  new Paragraph({ heading: H[level], pageBreakBefore: pageBreak, children: [new TextRun(text)] });
const para = (text, canhTrai = false) => new Paragraph({
  alignment: canhTrai ? AlignmentType.LEFT : AlignmentType.JUSTIFIED, children: runs(text),
});
const bullets = (items) => items.map((t) => new Paragraph({
  numbering: { reference: "bullet", level: 0 }, alignment: AlignmentType.JUSTIFIED, children: runs(t),
}));

function caption(text) {
  return new Paragraph({
    alignment: AlignmentType.CENTER, keepNext: true, spacing: { before: 120, after: 80 },
    children: [new TextRun({ text, italics: true, size: 24 })],
  });
}

// Ô bảng: chuỗi, hoặc { chu, nen, dam, giua }
function table(cap, widths, rows, coChu = 20) {
  const total = widths.reduce((a, b) => a + b, 0);
  const cols = widths.map((w) => Math.round((w / total) * CONTENT_WIDTH));
  cols[cols.length - 1] += CONTENT_WIDTH - cols.reduce((a, b) => a + b, 0);
  const border = { style: BorderStyle.SINGLE, size: 4, color: "808080" };
  const borders = { top: border, bottom: border, left: border, right: border };
  const tableRows = rows.map((cells, r) => new TableRow({
    tableHeader: r === 0,
    cantSplit: true,
    children: cells.map((c, i) => {
      const o = typeof c === "object" && c !== null ? c : { chu: c };
      const nen = r === 0 ? "D9D9D9" : o.nen;
      return new TableCell({
        width: { size: cols[i], type: WidthType.DXA },
        borders,
        verticalAlign: VerticalAlign.CENTER,
        margins: { top: 40, bottom: 40, left: 80, right: 80 },
        shading: nen ? { type: ShadingType.CLEAR, fill: nen, color: "auto" } : undefined,
        children: String(o.chu ?? "").split("\n").map((dong) => new Paragraph({
          alignment: o.giua ? AlignmentType.CENTER : AlignmentType.LEFT,
          spacing: { before: 0, after: 0, line: 240 },
          children: runs(dong, { size: coChu, bold: r === 0 || o.dam ? true : undefined }),
        })),
      });
    }),
  }));
  return [
    caption(cap),
    // FIXED: chuỗi dài không dấu cách không được kéo giãn cột ra ngoài lề
    new Table({ width: { size: CONTENT_WIDTH, type: WidthType.DXA }, columnWidths: cols, layout: TableLayoutType.FIXED, rows: tableRows }),
    new Paragraph({ spacing: { before: 0, after: 120 }, children: [] }),
  ];
}

function code(text, toiDa = 30) {
  let lines = String(text || "(không có đầu ra)").replace(/\r/g, "").split("\n");
  if (lines.length > toiDa) lines = [...lines.slice(0, toiDa), `... (còn ${lines.length - toiDa} dòng, xem file .log)`];
  // Dòng quá dài: cắt bớt để không tràn khổ giấy
  lines = lines.map((l) => (l.length > 110 ? l.slice(0, 107) + "..." : l));
  return lines.map((line, i) => new Paragraph({
    keepLines: true,
    indent: { left: 284 },
    spacing: { before: i === 0 ? 60 : 0, after: i === lines.length - 1 ? 160 : 0, line: 240 },
    shading: { type: ShadingType.CLEAR, fill: "F2F2F2", color: "auto" },
    children: [new TextRun({ text: line || " ", font: "Consolas", size: 16 })],
  }));
}

// ---------------------------------------------------------------
// 2. Dữ liệu
// ---------------------------------------------------------------
const TT = KQ.thong_tin;
const CA = KQ.cac_ca;
const TK = KQ.tong_ket;
const NHOM = [...new Set(CA.map((c) => c.nhom))];
const MA_NHOM = { "Khởi động & sức khoẻ": "HT", "Mạng": "MN", "Bảo mật & phân quyền": "BM",
  "Kết nối & luồng dữ liệu": "KN", "Vận hành & khôi phục": "VH" };
const tyLe = (a, b) => (b ? Math.round((a / b) * 1000) / 10 : 0);

// ---------------------------------------------------------------
// 3. Nội dung biên bản
// ---------------------------------------------------------------
const C = [];

C.push(new Paragraph({
  alignment: AlignmentType.CENTER, spacing: { before: 0, after: 120 },
  children: [new TextRun({ text: "BIÊN BẢN KIỂM THỬ HẠ TẦNG DATA PLATFORM", bold: true, size: 32 })],
}));
C.push(new Paragraph({
  alignment: AlignmentType.CENTER, spacing: { before: 0, after: 360 },
  children: [new TextRun({ text: `Dự án Data Lakehouse – nhóm 5 – thực hiện ${TT.thoi_diem_bat_dau}`, italics: true })],
}));

// 1. Mục đích
C.push(heading("h2", "1. Mục đích và phạm vi"));
C.push(para("Biên bản ghi lại kết quả **chạy thật** bộ test case hạ tầng trên stack Docker Compose của dự án: " +
  "mỗi ca có lệnh kiểm, kết quả mong đợi, kết quả đo được và bằng chứng (đầu ra của lệnh). " +
  "Phạm vi là phần Data Platform: dựng và cấu hình dịch vụ, mạng, bảo mật, đường kết nối giữa các thành phần, sao lưu và khôi phục. " +
  "Logic biến đổi dữ liệu (Bronze/Silver/Gold) và DAG thuộc phần Data Engineer/DataOps, không nằm trong biên bản này."));
C.push(...bullets([
  "**HT – Khởi động & sức khoẻ:** cấu hình compose, healthcheck, giới hạn RAM, xoay vòng log, chính sách restart, ghim phiên bản image.",
  "**MN – Mạng:** tách lakehouse_net / bi_net, cổng chỉ mở trên 127.0.0.1, cổng không xác thực không ra máy host.",
  "**BM – Bảo mật & phân quyền:** Trino HTTPS + mật khẩu + phân quyền theo file, quyền tối thiểu MinIO, Redis có mật khẩu, bí mật ngoài Git, Fernet key.",
  "**KN – Kết nối & luồng dữ liệu:** Spark → Iceberg REST → MinIO, Trino đọc iceberg/oracle, Superset SQL Lab, Airflow → Trino, email cảnh báo, Celery.",
  "**VH – Vận hành & khôi phục:** sao lưu Postgres, diễn tập khôi phục, MinIO versioning, dọn log, tắt/bật stack giữ dữ liệu.",
]));

// 2. Môi trường
C.push(heading("h2", "2. Môi trường thực nghiệm"));
C.push(...table("Bảng 1. Môi trường chạy kiểm thử", [3, 6], [
  ["Thông số", "Giá trị"],
  ["Thời điểm", `${TT.thoi_diem_bat_dau} → ${TT.thoi_diem_ket_thuc} (${TT.tong_thoi_gian_phut} phút)`],
  ["Máy / hệ điều hành", `${TT.may} – ${TT.he_dieu_hanh}`],
  ["Docker Engine / Compose", `${TT.docker_server} / ${TT.docker_compose}`],
  ["Tài nguyên cấp cho Docker", `${TT.docker_ram_gb} GB RAM, ${TT.docker_cpu} CPU`],
  ["Mã nguồn", `nhánh ${TT.git_nhanh}, commit ${TT.git_commit}`],
  ["Compose project", TT.compose_project],
  ["Số service", "15 service chạy dài + 4 service chạy 1 lần (init, dọn log)"],
], 22));

// 3. Phương pháp
C.push(heading("h2", "3. Phương pháp"));
C.push(para("Toàn bộ ca được chạy tự động bằng script **infrastructure/scripts/kiem_thu_ha_tang.ps1** (PowerShell, từ thư mục gốc repo, stack đang chạy). " +
  "Script gọi lệnh thật vào từng container (docker exec), API HTTP của Superset/Mailpit và Trino CLI qua HTTPS, rồi so đầu ra với kết quả mong đợi.", true));
C.push(...bullets([
  "**ĐẠT:** đo được và đúng mong đợi. **KHÔNG ĐẠT:** đo được và sai. **LỖI ĐO:** lệnh không chạy được, không được coi là đạt.",
  "Ca có ghi dữ liệu dùng đối tượng thử riêng (bảng lakehouse.platform_kiem_thu.t, thư mục _kiem_thu/ trên MinIO, DB restore_drill) và được xoá ở ca cuối (VH-07).",
  "Mật khẩu đọc từ .env và file credential của Trino, truyền vào container qua biến môi trường; mọi mật khẩu dài từ 8 ký tự được thay bằng *** trong file kết quả.",
  "Kết quả thô: file .json và .log cùng tên trong thư mục bao-cao/kiem-thu-ha-tang/.",
]));

// 4. Tổng hợp
C.push(heading("h2", "4. Tổng hợp kết quả"));
const dongNhom = NHOM.map((n) => {
  const ds = CA.filter((c) => c.nhom === n);
  const dat = ds.filter((c) => c.ket_qua === "DAT").length;
  return [`${MA_NHOM[n] || ""} – ${n}`, { chu: ds.length, giua: true }, { chu: dat, giua: true },
    { chu: ds.filter((c) => c.ket_qua === "KHONG DAT").length, giua: true },
    { chu: ds.filter((c) => c.ket_qua === "LOI DO").length, giua: true },
    { chu: `${tyLe(dat, ds.length)}%`, giua: true }];
});
C.push(...table("Bảng 2. Kết quả theo nhóm", [5, 1.4, 1.4, 1.8, 1.4, 1.6], [
  ["Nhóm", "Số ca", "Đạt", "Không đạt", "Lỗi đo", "Tỷ lệ đạt"],
  ...dongNhom,
  [{ chu: "Tổng", dam: true }, { chu: TK.tong, giua: true, dam: true }, { chu: TK.dat, giua: true, dam: true },
    { chu: TK.khong_dat, giua: true, dam: true }, { chu: TK.loi_do, giua: true, dam: true },
    { chu: `${tyLe(TK.dat, TK.tong)}%`, giua: true, dam: true }],
], 22));
C.push(para(`Kết luận: **${TK.dat}/${TK.tong} ca đạt**` +
  (TK.khong_dat + TK.loi_do === 0
    ? ", không có ca không đạt hoặc lỗi đo."
    : `, ${TK.khong_dat} ca không đạt, ${TK.loi_do} ca lỗi đo (phân tích ở mục 6).`)));

// 5. Chi tiết theo nhóm
C.push(heading("h2", "5. Kết quả chi tiết từng ca"));
let soBang = 3;
for (const n of NHOM) {
  const ds = CA.filter((c) => c.nhom === n);
  C.push(...table(`Bảng ${soBang++}. Nhóm ${MA_NHOM[n] || ""} – ${n}`, [1.1, 2.6, 3, 3.6, 1.3], [
    ["Mã", "Test case", "Kết quả mong đợi", "Kết quả thực tế", "Kết quả"],
    ...ds.map((c) => {
      const tt = TRANG_THAI[c.ket_qua] || { chu: c.ket_qua };
      return [{ chu: c.ma, dam: true }, c.ten, c.mong_doi, c.thuc_te, { chu: tt.chu, nen: tt.nen, giua: true, dam: true }];
    }),
  ], 18));
}

// 6. Nhận xét, rủi ro
C.push(heading("h2", "6. Nhận xét, phát hiện và rủi ro còn lại"));
const loi = CA.filter((c) => c.ket_qua !== "DAT");
if (loi.length) {
  C.push(para("Các ca chưa đạt:"));
  C.push(...bullets(loi.map((c) => `**${c.ma} ${c.ten}:** ${c.thuc_te}`)));
}
if (NX.nhan_xet && NX.nhan_xet.length) C.push(...bullets(NX.nhan_xet));
if (NX.rui_ro && NX.rui_ro.length) {
  C.push(...table(`Bảng ${soBang++}. Rủi ro còn lại và đề xuất`, [3, 3.5, 3.5], [["Rủi ro", "Bằng chứng", "Đề xuất"], ...NX.rui_ro], 20));
}

// 7. Chạy lại
C.push(heading("h2", "7. Cách chạy lại"));
C.push(...code([
  "# PowerShell, từ thư mục gốc repo, stack đang chạy (docker compose up -d)",
  "powershell -ExecutionPolicy Bypass -File infrastructure/scripts/kiem_thu_ha_tang.ps1",
  "#   -BoQuaKhoiDongLai : bỏ VH-05/VH-06 (stop/start cả stack)",
  "#   -ChiDonDep        : chỉ xoá dữ liệu thử còn sót",
  "# Sinh lại biên bản từ file kết quả:",
  "node bao-cao/nguon/build_kiem_thu.js bao-cao/kiem-thu-ha-tang/ket-qua-<giờ>.json bao-cao/Bien-ban-kiem-thu-ha-tang.docx bao-cao/kiem-thu-ha-tang/nhan-xet.json",
].join("\n")));

// Phụ lục: bằng chứng
C.push(heading("h2", "Phụ lục. Lệnh và bằng chứng từng ca", true));
for (const c of CA) {
  const tt = TRANG_THAI[c.ket_qua] || { chu: c.ket_qua };
  C.push(heading("h3", `${c.ma} – ${c.ten} [${tt.chu}]`));
  C.push(...bullets([
    `**Mục đích:** ${c.muc_dich}`,
    `**Lệnh:** ${c.lenh}`,
    `**Mong đợi:** ${c.mong_doi}`,
    `**Thực tế:** ${c.thuc_te} (lúc ${c.luc}, ${c.thoi_gian_giay} s)`,
  ]));
  C.push(...code(c.bang_chung, 25));
}

// ---------------------------------------------------------------
// 4. Xuất file
// ---------------------------------------------------------------
const doc = new Document({
  creator: "Nhóm dự án Data Lakehouse – Data Platform",
  title: "Biên bản kiểm thử hạ tầng Data Platform",
  styles: {
    default: {
      document: { run: { font: FONT, size: 26 }, paragraph: { spacing: { before: 0, after: 120, line: 312 } } },
      heading1: { run: { font: FONT, size: 32, bold: true, color: "000000" },
        paragraph: { alignment: AlignmentType.CENTER, spacing: { before: 0, after: 240 }, keepNext: true } },
      heading2: { run: { font: FONT, size: 28, bold: true, color: "000000" },
        paragraph: { spacing: { before: 240, after: 120 }, keepNext: true } },
      heading3: { run: { font: FONT, size: 24, bold: true, italics: true, color: "000000" },
        paragraph: { spacing: { before: 180, after: 60 }, keepNext: true } },
    },
  },
  numbering: {
    config: [{
      reference: "bullet",
      levels: [{ level: 0, format: LevelFormat.BULLET, text: "•", alignment: AlignmentType.LEFT,
        style: { paragraph: { indent: { left: 567, hanging: 283 } } } }],
    }],
  },
  sections: [{
    properties: {
      page: { size: { width: 11906, height: 16838 }, margin: { top: 1134, bottom: 1134, left: 1701, right: 1134 } },
    },
    footers: {
      default: new Footer({ children: [new Paragraph({ alignment: AlignmentType.CENTER,
        children: [new TextRun({ children: ["Trang ", PageNumber.CURRENT, " / ", PageNumber.TOTAL_PAGES], size: 20 })] })] }),
    },
    children: C,
  }],
});

Packer.toBuffer(doc).then((buf) => {
  fs.writeFileSync(OUT, buf);
  console.log("Da ghi", OUT);
});
