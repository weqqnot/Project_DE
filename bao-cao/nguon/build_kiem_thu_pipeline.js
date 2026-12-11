// Sinh biên bản kiểm thử pipeline + giám sát vận hành (Word, có ảnh thực nghiệm dưới từng ca)
// từ kết quả của infrastructure/scripts/kiem_thu_pipeline.py.
// Chạy (từ thư mục gốc repo):
//   node bao-cao/nguon/build_kiem_thu_pipeline.js bao-cao/kiem-thu-pipeline bao-cao/Bien-ban-kiem-thu-pipeline-giam-sat.docx
// Thư mục vào cần có: ket-qua.json, trang-thai.json, anh/*.png, nhan-xet.json (không bắt buộc)
// nhan-xet.json: { "nhan_xet": ["..."], "de_xuat": [["Vấn đề", "Bằng chứng", "Giải pháp đề xuất", "Phụ trách"], ...] }
// Cùng font, khổ giấy, lề với build_kiem_thu.js (Times New Roman 13, A4, lề trái 3 cm).
const fs = require("fs");
const path = require("path");
const { execSync } = require("child_process");
const {
  Document, Packer, Paragraph, TextRun, Table, TableRow, TableCell, WidthType, ShadingType, ImageRun,
  AlignmentType, HeadingLevel, LevelFormat, BorderStyle, VerticalAlign, Footer, PageNumber, TableLayoutType,
} = require("docx");

const [THU_MUC, OUT] = process.argv.slice(2);
if (!THU_MUC || !OUT) {
  console.error("Cach dung: node build_kiem_thu_pipeline.js <thu muc ket qua> <ra.docx>");
  process.exit(1);
}
const docJson = (p) => JSON.parse(fs.readFileSync(p, "utf8").replace(/^﻿/, ""));
const KQ = docJson(path.join(THU_MUC, "ket-qua.json"));
const TT = docJson(path.join(THU_MUC, "trang-thai.json"));
const FILE_NX = path.join(THU_MUC, "nhan-xet.json");
const NX = fs.existsSync(FILE_NX) ? docJson(FILE_NX) : { nhan_xet: [], de_xuat: [] };

const FONT = "Times New Roman";
const CONTENT_WIDTH = 9071;      // A4 21 cm - lề trái 3 cm - lề phải 2 cm, đơn vị DXA
const ANH_RONG_TOI_DA = 600;     // px (~16 cm ở 96 dpi) = vừa khổ chữ
const ANH_CAO_TOI_DA = 760;

const TRANG_THAI = {
  "DAT": { chu: "ĐẠT", nen: "E2EFDA" },
  "KHONG DAT": { chu: "KHÔNG ĐẠT", nen: "F8CBAD" },
  "LOI DO": { chu: "LỖI ĐO", nen: "FFF2CC" },
};

// ---------------------------------------------------------------
// 1. Khối nội dung (giống build_kiem_thu.js)
// ---------------------------------------------------------------
function runs(text, opts = {}) {
  return String(text).split(/(\*\*[^*]+\*\*)/).filter(Boolean).map((part) =>
    part.startsWith("**")
      ? new TextRun({ text: part.slice(2, -2), bold: true, ...opts })
      : new TextRun({ text: part, ...opts }));
}
const H = { h2: HeadingLevel.HEADING_2, h3: HeadingLevel.HEADING_3 };
const heading = (level, text, pageBreak = false) =>
  new Paragraph({ heading: H[level], pageBreakBefore: pageBreak, children: [new TextRun(text)] });
const para = (text, canhTrai = false) => new Paragraph({
  alignment: canhTrai ? AlignmentType.LEFT : AlignmentType.JUSTIFIED, children: runs(text),
});
const bullets = (items) => items.map((t) => new Paragraph({
  numbering: { reference: "bullet", level: 0 }, alignment: AlignmentType.JUSTIFIED, children: runs(t),
}));
const caption = (text) => new Paragraph({
  alignment: AlignmentType.CENTER, keepNext: true, spacing: { before: 120, after: 80 },
  children: [new TextRun({ text, italics: true, size: 24 })],
});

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
    new Table({ width: { size: CONTENT_WIDTH, type: WidthType.DXA }, columnWidths: cols, layout: TableLayoutType.FIXED, rows: tableRows }),
    new Paragraph({ spacing: { before: 0, after: 120 }, children: [] }),
  ];
}

function code(text, toiDa = 30) {
  let lines = String(text || "(không có đầu ra)").replace(/\r/g, "").split("\n");
  if (lines.length > toiDa) lines = [...lines.slice(0, toiDa), `... (còn ${lines.length - toiDa} dòng, xem nhat-ky.log)`];
  lines = lines.map((l) => (l.length > 110 ? l.slice(0, 107) + "..." : l));
  return lines.map((line, i) => new Paragraph({
    keepLines: true,
    indent: { left: 284 },
    spacing: { before: i === 0 ? 60 : 0, after: i === lines.length - 1 ? 160 : 0, line: 240 },
    shading: { type: ShadingType.CLEAR, fill: "F2F2F2", color: "auto" },
    children: [new TextRun({ text: line || " ", font: "Consolas", size: 16 })],
  }));
}

// Kích thước PNG đọc từ phần đầu file (IHDR): rộng ở byte 16-19, cao ở byte 20-23
function kichThuocPng(buf) {
  return { w: buf.readUInt32BE(16), h: buf.readUInt32BE(20) };
}

let soHinh = 1;
function hinh(file, chuThich) {
  const duong = path.join(THU_MUC, "anh", file);
  if (!fs.existsSync(duong)) return [para(`(Thiếu ảnh ${file})`)];
  const buf = fs.readFileSync(duong);
  const { w, h } = kichThuocPng(buf);
  const tiLe = Math.min(ANH_RONG_TOI_DA / w, ANH_CAO_TOI_DA / h, 1);
  return [
    new Paragraph({
      alignment: AlignmentType.CENTER, keepNext: true, spacing: { before: 120, after: 40 },
      children: [new ImageRun({ type: "png", data: buf, transformation: { width: Math.round(w * tiLe), height: Math.round(h * tiLe) } })],
    }),
    new Paragraph({
      alignment: AlignmentType.CENTER, spacing: { before: 0, after: 160 },
      children: [new TextRun({ text: `Hình ${soHinh++}. ${chuThich} (anh/${file})`, italics: true, size: 22 })],
    }),
  ];
}

// ---------------------------------------------------------------
// 2. Dữ liệu
// ---------------------------------------------------------------
const CA = KQ.cac_ca;
const NHOM = [...new Set(CA.map((c) => c.nhom))];
const MA_NHOM = { "Pipeline dữ liệu": "PL", "Giám sát & cảnh báo": "GS", "Vận hành & xử lý sự cố": "VHP" };
const TK = {
  tong: CA.length,
  dat: CA.filter((c) => c.ket_qua === "DAT").length,
  khong_dat: CA.filter((c) => c.ket_qua === "KHONG DAT").length,
  loi_do: CA.filter((c) => c.ket_qua === "LOI DO").length,
};
const tyLe = (a, b) => (b ? Math.round((a / b) * 1000) / 10 : 0);
const soAnh = CA.reduce((n, c) => n + (c.anh || []).length, 0);
let git = "?";
try { git = execSync("git rev-parse --abbrev-ref HEAD").toString().trim() + ", commit " + execSync("git rev-parse --short HEAD").toString().trim(); } catch (e) { /* bỏ qua */ }
const runId = (k) => (TT[k] ? TT[k].run_id : "(chưa chạy)");
const fmt = (n) => Number(n).toLocaleString("vi-VN");

// ---------------------------------------------------------------
// 3. Nội dung
// ---------------------------------------------------------------
const C = [];
C.push(new Paragraph({
  alignment: AlignmentType.CENTER, spacing: { before: 0, after: 120 },
  children: [new TextRun({ text: "BIÊN BẢN KIỂM THỬ PIPELINE VÀ GIÁM SÁT VẬN HÀNH", bold: true, size: 32 })],
}));
C.push(new Paragraph({
  alignment: AlignmentType.CENTER, spacing: { before: 0, after: 360 },
  children: [new TextRun({ text: `Dự án Data Lakehouse – nhóm 5 – thực hiện ${TT.bat_dau || ""} → ${TT.ket_thuc || ""}`, italics: true })],
}));

C.push(heading("h2", "1. Mục đích và phạm vi"));
C.push(para("Biên bản ghi lại kết quả **chạy thật** luồng dữ liệu chính (full_pipeline_DAG → bronze → silver → gold) với 3 bộ dữ liệu thử, " +
  "cùng các cơ chế giám sát và vận hành đi kèm: nhật ký audit, tách dòng lỗi (quarantine), email cảnh báo của Airflow, cảnh báo SQL của Superset, " +
  "tài nguyên container, xử lý sự cố và lùi dữ liệu. Mỗi ca có kết quả mong đợi, kết quả đo được, bằng chứng (đầu ra lệnh / SQL) và " +
  `**ảnh chụp thực nghiệm** (tổng ${soAnh} ảnh).`));
C.push(para("Code DAG, Spark job và luật DQ thuộc Data Engineer / DataOps: biên bản chỉ chạy và quan sát, không sửa. " +
  "Lỗi phát hiện ở phần đó được ghi thành đề xuất bàn giao (mục 6)."));
C.push(...bullets([
  "**PL – Pipeline dữ liệu:** trạng thái DAG, nạp đủ 2 nguồn, khử trùng, SCD2, đối soát Gold, nhật ký, chạy lại không nhân đôi, xử lý lại theo ngày, tách dòng lỗi, dừng đúng chỗ khi file sai cấu trúc.",
  "**GS – Giám sát & cảnh báo:** thư thành công / lỗi / dừng, nội dung và link của thư, cảnh báo Superset, truy vết dòng lỗi, Spark, RAM container, dữ liệu trên MinIO.",
  "**VHP – Vận hành & xử lý sự cố:** sự cố có sẵn trước kiểm thử, mốc nạp không tiến khi lỗi, sửa file chạy lại, lùi snapshot, dọn dẹp trả nguyên trạng.",
]));

C.push(heading("h2", "2. Môi trường và dữ liệu thử"));
C.push(...table("Bảng 1. Môi trường chạy kiểm thử", [3, 6], [
  ["Thông số", "Giá trị"],
  ["Thời điểm", `${TT.bat_dau || ""} → ${TT.ket_thuc || ""}`],
  ["Mã nguồn", git],
  ["Stack", "Docker Compose (15 service): Airflow 2.9.3, Spark 3.5.5, Iceberg 1.6.1 (REST catalog), MinIO, Trino 455, Superset 3.1, Oracle XE, Mailpit"],
  ["Email trong lúc thử", "Airflow tạm gửi vào Mailpit (http://localhost:8025); cấu hình SMTP thật trong .env được khôi phục ở VHP-04"],
  ["Ảnh chụp", "Playwright + Microsoft Edge chạy ẩn, đăng nhập Airflow / Superset / MinIO bằng tài khoản admin, chụp sau khi đăng nhập"],
], 22));
C.push(...table("Bảng 2. Bộ dữ liệu thử (infrastructure/testdata/bo-thu-1210) và lượt chạy", [1.3, 3.8, 3.4, 3.6], [
  ["Bộ", "Nội dung", "Kỳ vọng", "run_id"],
  ["1", "Dữ liệu sạch ngày 10/12: khách/sản phẩm mới, đổi địa chỉ, tăng giá, xoá mềm, 50 dòng sales gửi lặp, 100 dòng Oracle sửa", "SUCCESS, quarantine +0", runId("bo1")],
  ["–", "Chạy lại không có dữ liệu mới", "Bronze Skipped, không đổi số dòng", runId("chay_lai")],
  ["–", "Xử lý lại ngày 10/12 (from_date/to_date)", "load_mode reload, Silver/Gold không đổi", runId("backfill")],
  ["2", "Dòng hỏng ngày 11/12, mỗi dòng vi phạm đúng 1 luật", "SUCCESS, quarantine +1.716, cảnh báo Superset kêu", runId("bo2")],
  ["3", "File sales 12/12 thiếu cột quantity", "Bronze failed sau 1 lần thử lại, thư lỗi + thư dừng", runId("bo3")],
  ["–", "Sửa file (thêm cột) rồi chạy lại", "SUCCESS, +100 dòng mỗi tầng", runId("khac_phuc")],
], 18));

C.push(heading("h2", "3. Phương pháp"));
C.push(para("Script **infrastructure/scripts/kiem_thu_pipeline.py** chạy từng giai đoạn: chuẩn bị (email về Mailpit) → ghi mốc số dòng và snapshot " +
  "mọi bảng → bộ 1 → chạy lại → xử lý lại → bộ 2 → bộ 3 → khắc phục → thư thử → giám sát → dọn dẹp. Mỗi bộ: ghi Oracle bằng oracle.sql " +
  "(tự kiểm, lệch thì ROLLBACK), chép CSV ngay trước khi trigger, chờ full_pipeline_DAG xong, đo số dòng trước/sau qua Trino và so với " +
  "ky-vong.md của bộ dữ liệu. Ảnh: trang Graph của từng DAG, SQL Lab của Superset với đúng câu SQL đối chiếu, thư trong Mailpit, " +
  "Spark master, MinIO Console; ca không có giao diện thì chụp đầu ra lệnh.", true));
C.push(...bullets([
  "**ĐẠT:** đo được và đúng mong đợi. **KHÔNG ĐẠT:** đo được và sai. **LỖI ĐO:** không đo được, không được coi là đạt.",
  "Mật khẩu chỉ đọc từ .env / file credential của Trino; mọi giá trị bí mật trong file kết quả bị thay bằng ***.",
  "Sau kiểm thử mọi bảng lakehouse được lùi về snapshot mốc, Oracle dọn bằng 99-don-dep.sql, file CSV thử và cảnh báo thử bị xoá; " +
  "nhật ký audit (etl_run_log, dq_check_results) được giữ lại làm bằng chứng.",
  "Kết quả thô: bao-cao/kiem-thu-pipeline/ket-qua.json, trang-thai.json, nhat-ky.log và thư mục anh/.",
]));

C.push(heading("h2", "4. Tổng hợp kết quả"));
let soBang = 3;
C.push(...table(`Bảng ${soBang++}. Kết quả theo nhóm`, [5, 1.4, 1.4, 1.8, 1.4, 1.6], [
  ["Nhóm", "Số ca", "Đạt", "Không đạt", "Lỗi đo", "Tỷ lệ đạt"],
  ...NHOM.map((n) => {
    const ds = CA.filter((c) => c.nhom === n);
    const dat = ds.filter((c) => c.ket_qua === "DAT").length;
    return [`${MA_NHOM[n] || ""} – ${n}`, { chu: ds.length, giua: true }, { chu: dat, giua: true },
      { chu: ds.filter((c) => c.ket_qua === "KHONG DAT").length, giua: true },
      { chu: ds.filter((c) => c.ket_qua === "LOI DO").length, giua: true }, { chu: `${tyLe(dat, ds.length)}%`, giua: true }];
  }),
  [{ chu: "Tổng", dam: true }, { chu: TK.tong, giua: true, dam: true }, { chu: TK.dat, giua: true, dam: true },
    { chu: TK.khong_dat, giua: true, dam: true }, { chu: TK.loi_do, giua: true, dam: true },
    { chu: `${tyLe(TK.dat, TK.tong)}%`, giua: true, dam: true }],
], 22));
C.push(para(`Kết luận: **${TK.dat}/${TK.tong} ca đạt**` +
  (TK.khong_dat + TK.loi_do === 0 ? "." : `, ${TK.khong_dat} ca không đạt, ${TK.loi_do} ca lỗi đo (phân tích và đề xuất ở mục 6).`)));

C.push(heading("h2", "5. Kết quả từng ca"));
for (const n of NHOM) {
  const ds = CA.filter((c) => c.nhom === n);
  C.push(...table(`Bảng ${soBang++}. Nhóm ${MA_NHOM[n] || ""} – ${n}`, [1.2, 2.6, 3, 3.6, 1.3], [
    ["Mã", "Test case", "Kết quả mong đợi", "Kết quả thực tế", "Kết quả"],
    ...ds.map((c) => {
      const tt = TRANG_THAI[c.ket_qua] || { chu: c.ket_qua };
      return [{ chu: c.ma, dam: true }, c.ten, c.mong_doi, c.thuc_te, { chu: tt.chu, nen: tt.nen, giua: true, dam: true }];
    }),
  ], 18));
}

C.push(heading("h2", "6. Phát hiện và đề xuất giải pháp"));
const chuaDat = CA.filter((c) => c.ket_qua !== "DAT");
if (chuaDat.length) {
  C.push(para("Các ca chưa đạt:"));
  C.push(...bullets(chuaDat.map((c) => `**${c.ma} ${c.ten}:** ${c.thuc_te}`)));
}
if (NX.nhan_xet && NX.nhan_xet.length) C.push(...bullets(NX.nhan_xet));
if (NX.de_xuat && NX.de_xuat.length) {
  C.push(...table(`Bảng ${soBang++}. Đề xuất giải pháp`, [2.6, 3, 3.8, 1.4],
    [["Vấn đề", "Bằng chứng", "Giải pháp đề xuất", "Phụ trách"], ...NX.de_xuat], 18));
}

C.push(heading("h2", "7. Cách chạy lại"));
C.push(...code([
  "# Từ thư mục gốc repo, stack đang chạy; sinh dữ liệu thử 1 lần:",
  "python infrastructure/testdata/bo-thu-1210/sinh_du_lieu.py",
  "pip install --user playwright        # dùng Edge có sẵn, không tải trình duyệt",
  "python -X utf8 infrastructure/scripts/kiem_thu_pipeline.py --giai-doan chuan-bi moc bo1 chay-lai backfill",
  "python -X utf8 infrastructure/scripts/kiem_thu_pipeline.py --giai-doan bo2 bo3 khac-phuc smoke giam-sat",
  "python -X utf8 infrastructure/scripts/kiem_thu_pipeline.py --giai-doan don-dep   # luôn chạy, kể cả khi giữa chừng lỗi",
  "node bao-cao/nguon/build_kiem_thu_pipeline.js bao-cao/kiem-thu-pipeline bao-cao/Bien-ban-kiem-thu-pipeline-giam-sat.docx",
].join("\n")));

C.push(heading("h2", "Phụ lục. Bằng chứng và ảnh thực nghiệm từng ca", true));
for (const c of CA) {
  const tt = TRANG_THAI[c.ket_qua] || { chu: c.ket_qua };
  C.push(heading("h3", `${c.ma} – ${c.ten} [${tt.chu}]`));
  C.push(...bullets([
    `**Mục đích:** ${c.muc_dich}`,
    `**Thao tác:** ${c.lenh}`,
    `**Mong đợi:** ${c.mong_doi}`,
    `**Thực tế:** ${c.thuc_te} (lúc ${c.luc}, ${c.thoi_gian_giay} s)`,
  ]));
  for (const a of c.anh || []) C.push(...hinh(a.file, a.chu_thich));
  C.push(...code(c.bang_chung, 28));
}

// ---------------------------------------------------------------
// 4. Xuất file
// ---------------------------------------------------------------
const doc = new Document({
  creator: "Nhóm dự án Data Lakehouse – Data Platform",
  title: "Biên bản kiểm thử pipeline và giám sát vận hành",
  styles: {
    default: {
      document: { run: { font: FONT, size: 26 }, paragraph: { spacing: { before: 0, after: 120, line: 312 } } },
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
  console.log("Da ghi", OUT, "-", CA.length, "ca,", soAnh, "anh");
});
