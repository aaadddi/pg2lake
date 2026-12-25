// Adds a Copy button to every block of commands.
for (const block of document.querySelectorAll("pre")) {
  const code = block.querySelector("code");
  const isOutput = code?.matches(".language-text, .language-diagram");   // shown to read, not to run
  if (!code || !navigator.clipboard || isOutput) continue;
  const button = document.createElement("button");
  button.type = "button";
  button.className = "copy";
  button.textContent = "Copy";
  button.addEventListener("click", async () => {
    try {
      await navigator.clipboard.writeText(code.textContent.trim());
      button.textContent = "Copied";
    } catch {
      button.textContent = "Select the text to copy";
    }
    setTimeout(() => (button.textContent = "Copy"), 1600);
  });
  const frame = document.createElement("div");
  frame.className = "code";
  block.replaceWith(frame);
  frame.append(block, button);
}
