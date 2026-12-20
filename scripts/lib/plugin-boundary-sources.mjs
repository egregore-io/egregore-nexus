// All scanners use the same exclusions, including sibling source trees.
export function testSource(path) {
  return /(?:^|\/)(?:tests?|__tests__|fixtures?|__fixtures__|test-fixtures|testdata|benches)(?:\/|$)|(?:^|\/)(?:test_[^/]+|vitest\.setup|[^/]+(?:\.test|\.spec|\.case|_tests?|-smoke))\.[^.]+$/i.test(path);
}

// Keep source coordinates intact. Never let a cfg on a field or import
// suppress the remainder of a Rust file.
export function productionSource(path, text) {
  if (!path.endsWith(".rs")) return text;
  const lines = text.split("\n");
  for (let i = 0; i < lines.length; i++) {
    const match = lines[i].match(/^(\s*)#\[(?:cfg\(test\)|(?:tokio::)?test(?:\(.*\))?)\]/);
    if (!match) continue;
    const indent = match[1];
    let start = i + 1;
    while (start < lines.length && /^\s*(?:#\[.*\]|\/\/.*)?$/.test(lines[start])) start++;
    const declaration = lines[start]?.trimStart() ?? "";
    if (!/^(?:pub(?:\([^)]*\))?\s+)?(?:async\s+)?(?:mod|fn)\s/.test(declaration)) continue;
    let end = start;
    if (!/[;}](?:\s*\/\/.*)?\s*$/.test(declaration)) {
      while (end < lines.length && lines[end].trimEnd() !== indent + "}") end++;
      if (end === lines.length) continue;
    }
    for (let j = i; j <= end; j++) lines[j] = " ".repeat(lines[j].length);
    i = end;
  }
  return lines.join("\n");
}
