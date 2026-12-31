// SpeedyDB Browser OPFS Persistence Bridge
// Stores and restores `SPDBWSM1` columnar blobs inside the browser's Origin Private File System.

export async function opfsSave(fileName, uint8Bytes) {
  const root = await navigator.storage.getDirectory();
  const handle = await root.getFileHandle(fileName, { create: true });
  const writable = await handle.createWritable();
  await writable.write(uint8Bytes);
  await writable.close();
}

export async function opfsLoad(fileName) {
  const root = await navigator.storage.getDirectory();
  const handle = await root.getFileHandle(fileName);
  const file = await handle.getFile();
  return new Uint8Array(await file.arrayBuffer());
}

export async function opfsList() {
  const root = await navigator.storage.getDirectory();
  const names = [];
  for await (const [name, entry] of root.entries()) {
    if (entry.kind === "file") names.push(name);
  }
  return names;
}
