/** Metadata as rows for the metadata table. */
export function metadataEntries(metadata: Record<string, string> | null | undefined): { key: string; value: string }[] {
  return Object.entries(metadata ?? {}).map(([key, value]) => ({ key, value }));
}
