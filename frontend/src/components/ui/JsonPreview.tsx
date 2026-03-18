interface JsonPreviewProps {
  data: unknown;
}

export function JsonPreview({ data }: JsonPreviewProps) {
  return <pre className="json">{JSON.stringify(data, null, 2)}</pre>;
}
