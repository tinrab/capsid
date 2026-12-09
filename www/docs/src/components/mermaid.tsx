import { useTheme } from 'fumadocs-ui/provider/base';
import { useEffect, useId, useState } from 'react';

export function Mermaid({ chart }: { chart: string }) {
  const id = `mermaid-${useId().replaceAll(/[^a-zA-Z0-9]/g, '')}`;
  const { resolvedTheme } = useTheme();
  const [svg, setSvg] = useState<string>();

  useEffect(() => {
    let current = true;

    // Mermaid needs a browser and is large, so only pages with a diagram load it.
    async function draw() {
      const { default: mermaid } = await import('mermaid');
      mermaid.initialize({
        startOnLoad: false,
        securityLevel: 'strict',
        fontFamily: 'inherit',
        theme: resolvedTheme === 'dark' ? 'dark' : 'neutral',
      });
      const result = await mermaid.render(id, chart);
      if (current) setSvg(result.svg);
    }

    draw().catch((error: unknown) => console.error('cannot draw the diagram', error));
    return () => {
      current = false;
    };
  }, [chart, id, resolvedTheme]);

  // The source stands in until the diagram is drawn, and stays without JavaScript.
  if (!svg) {
    return (
      <pre className="overflow-x-auto rounded-lg border bg-fd-card p-4 text-[13px]">{chart}</pre>
    );
  }

  return (
    <div
      className="my-6 overflow-x-auto [&_svg]:mx-auto"
      // eslint-disable-next-line react/no-danger
      dangerouslySetInnerHTML={{ __html: svg }}
    />
  );
}
