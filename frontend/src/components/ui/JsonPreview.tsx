interface JsonPreviewProps {
  data: unknown;
}

export function JsonPreview({ data }: JsonPreviewProps) {
  return (
    <pre className="m-0 max-h-[300px] overflow-auto whitespace-pre-wrap rounded-[10px] border border-(--border) bg-(--panel-soft) p-2.5 font-mono text-[0.76rem]">
      {JSON.stringify(data, null, 2)}
    </pre>
  );
}
