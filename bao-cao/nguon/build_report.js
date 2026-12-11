// Sinh file Word gồm chương 1, 2, 4 từ nội dung khai báo trong ch1_new.js, ch2_new.json, ch4_new.js.
// Cú pháp khối: ["h1", text, {pageBreak}] | ["h2"|"h3"|"p", text] | ["ul", [items]]
//               | ["table", {caption, widths, rows, note}] | ["fig", placeholder, caption]
//               | ["img", path, caption, widthCm] | ["code", [lines]]. **chữ đậm** trong p, ul, ô bảng.
// Chạy: HINH_DIR=<thư mục hình> node build_report.js <file .docx ra>
const fs = require("fs");
const {
  Document, Packer, Paragraph, TextRun, Table, TableRow, TableCell, WidthType, ImageRun,
  ShadingType, AlignmentType, HeadingLevel, LevelFormat, BorderStyle, VerticalAlign,
} = require("docx");

const OUT = process.argv[2];
const FONT = "Times New Roman";
const CONTENT_WIDTH = 9071; // A4 21 cm - lề trái 3 cm - lề phải 2 cm, đơn vị DXA

// 1. Tách **đậm** thành các TextRun
function runs(text, opts = {}) {
  return text.split(/(\*\*[^*]+\*\*)/).filter(Boolean).map((part) =>
    part.startsWith("**")
      ? new TextRun({ text: part.slice(2, -2), bold: true, ...opts })
      : new TextRun({ text: part, ...opts }));
}

// 2. Các khối nội dung
const H = { h1: HeadingLevel.HEADING_1, h2: HeadingLevel.HEADING_2, h3: HeadingLevel.HEADING_3 };

function heading(level, text, opts = {}) {
  return new Paragraph({ heading: H[level], pageBreakBefore: !!opts.pageBreak, children: [new TextRun(text)] });
}

function para(text) {
  return new Paragraph({ alignment: AlignmentType.JUSTIFIED, children: runs(text) });
}

function bullets(items) {
  return items.map((t) => new Paragraph({
    numbering: { reference: "bullet", level: 0 },
    alignment: AlignmentType.JUSTIFIED,
    children: runs(t),
  }));
}

// keepNext: chú thích bảng (đặt trên bảng) dính với bảng; chú thích hình (đặt dưới hình) thì không
function caption(text, keepNext = true) {
  return new Paragraph({
    alignment: AlignmentType.CENTER, keepNext, spacing: { before: 120, after: 80 },
    children: [new TextRun({ text, italics: true, size: 24 })],
  });
}

function table({ caption: cap, widths, rows, note }) {
  const total = widths.reduce((a, b) => a + b, 0);
  const cols = widths.map((w) => Math.round((w / total) * CONTENT_WIDTH));
  cols[cols.length - 1] += CONTENT_WIDTH - cols.reduce((a, b) => a + b, 0);
  const border = { style: BorderStyle.SINGLE, size: 4, color: "808080" };
  const borders = { top: border, bottom: border, left: border, right: border };
  const tableRows = rows.map((cells, r) => new TableRow({
    tableHeader: r === 0,
    cantSplit: true,
    children: cells.map((c, i) => new TableCell({
      width: { size: cols[i], type: WidthType.DXA },
      borders,
      verticalAlign: VerticalAlign.CENTER,
      margins: { top: 40, bottom: 40, left: 80, right: 80 },
      shading: r === 0 ? { type: ShadingType.CLEAR, fill: "D9D9D9", color: "auto" } : undefined,
      children: [new Paragraph({
        spacing: { before: 0, after: 0, line: 240 },
        children: runs(c, { size: 22, bold: r === 0 ? true : undefined }),
      })],
    })),
  }));
  const after = note
    ? new Paragraph({ alignment: AlignmentType.JUSTIFIED, spacing: { before: 60, after: 120, line: 260 },
        children: [new TextRun({ text: note, italics: true, size: 22 })] })
    : new Paragraph({ spacing: { before: 0, after: 60 }, children: [] });
  return [
    caption(cap),
    new Table({ width: { size: CONTENT_WIDTH, type: WidthType.DXA }, columnWidths: cols, rows: tableRows }),
    after,
  ];
}

function figure(placeholder, cap, pad = 1500) {
  // Ô giữ chỗ cao khoảng 6 cm, để chèn hình có sẵn trên Google Doc
  const dash = { style: BorderStyle.DASHED, size: 6, color: "999999", space: 60 };
  return [
    new Paragraph({
      alignment: AlignmentType.CENTER, keepNext: true,
      spacing: { before: pad, after: pad },
      border: { top: dash, bottom: dash, left: dash, right: dash },
      children: [new TextRun({ text: placeholder, color: "C00000", italics: true })],
    }),
    caption(cap, false),
  ];
}

function pngSize(path) {
  const buf = fs.readFileSync(path);
  return { buf, w: buf.readUInt32BE(16), h: buf.readUInt32BE(20) };
}

function image(path, cap, widthCm) {
  const { buf, w, h } = pngSize(path);
  const width = Math.round((widthCm / 2.54) * 96); // docx tính theo pixel 96 dpi
  return [
    new Paragraph({
      alignment: AlignmentType.CENTER, keepNext: true, spacing: { before: 120, after: 0 },
      children: [new ImageRun({ type: "png", data: buf, transformation: { width, height: Math.round(width * h / w) } })],
    }),
    caption(cap, false),
  ];
}

function code(lines) {
  return lines.map((line, i) => new Paragraph({
    keepNext: i < lines.length - 1,
    keepLines: true,
    indent: { left: 284 },
    spacing: { before: i === 0 ? 60 : 0, after: i === lines.length - 1 ? 160 : 0, line: 240 },
    shading: { type: ShadingType.CLEAR, fill: "F2F2F2", color: "auto" },
    children: [new TextRun({ text: line || " ", font: "Consolas", size: 18 })],
  }));
}

function render(block) {
  const [kind, a, b, c] = block;
  if (kind in H) return [heading(kind, a, b || {})];
  if (kind === "p") return [para(a)];
  if (kind === "ul") return bullets(a);
  if (kind === "table") return table(a);
  if (kind === "fig") return figure(a, b, c);
  if (kind === "img") {
    const dir = process.env.HINH_DIR || "";
    const path = String(a).startsWith("HINH/") ? dir + "/" + String(a).slice(5) : a;
    return image(path, b, c);
  }
  if (kind === "code") return code(a);
  throw new Error("Khối không hỗ trợ: " + kind);
}

// 3. Nội dung
const CONTENT = [
  ...require("./ch1_new.js"),
  ...JSON.parse(fs.readFileSync(__dirname + "/ch2_new.json", "utf8")),
  ...require("./ch4_new.js"),
];

const doc = new Document({
  creator: "Nhóm dự án Data Lakehouse",
  title: "Báo cáo Data Lakehouse – Chương 1, 2, 4",
  styles: {
    default: {
      document: {
        run: { font: FONT, size: 26 },
        paragraph: { spacing: { before: 0, after: 120, line: 312 } },
      },
      heading1: {
        run: { font: FONT, size: 32, bold: true, color: "000000" },
        paragraph: { alignment: AlignmentType.CENTER, spacing: { before: 0, after: 240 }, keepNext: true },
      },
      heading2: {
        run: { font: FONT, size: 28, bold: true, color: "000000" },
        paragraph: { spacing: { before: 240, after: 120 }, keepNext: true },
      },
      heading3: {
        run: { font: FONT, size: 26, bold: true, italics: true, color: "000000" },
        paragraph: { spacing: { before: 180, after: 100 }, keepNext: true },
      },
    },
  },
  numbering: {
    config: [{
      reference: "bullet",
      levels: [{
        level: 0, format: LevelFormat.BULLET, text: "•", alignment: AlignmentType.LEFT,
        style: { paragraph: { indent: { left: 567, hanging: 283 } } },
      }],
    }],
  },
  sections: [{
    properties: {
      page: {
        size: { width: 11906, height: 16838 },
        margin: { top: 1134, bottom: 1134, left: 1701, right: 1134 },
      },
    },
    children: CONTENT.flatMap(render),
  }],
});

Packer.toBuffer(doc).then((buf) => {
  fs.writeFileSync(OUT, buf);
  console.log("Đã ghi", OUT);
});
