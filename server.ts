import express from 'express';
import fs from 'fs';
import path from 'path';
import JSZip from 'jszip';
import { createServer as createViteServer } from 'vite';
import { TransportWarehouseEngine } from './src/etl/engine.ts';

const PORT = 3000;
const LAB_DIR = path.resolve(process.cwd(), 'lab_var8');
const RAW_DIR = path.join(LAB_DIR, 'data', 'raw');

interface LabFileItem {
  path: string;
  name: string;
  category: string;
  language: string;
  content: string;
}

function collectLabFiles(dir: string, baseDir: string): LabFileItem[] {
  const entries = fs.readdirSync(dir, { withFileTypes: true });
  const results: LabFileItem[] = [];
  for (const entry of entries) {
    if (entry.name === '__pycache__') continue;
    const fullPath = path.join(dir, entry.name);
    if (entry.isDirectory()) {
      results.push(...collectLabFiles(fullPath, baseDir));
    } else {
      const relPath = path.relative(baseDir, fullPath).replace(/\\/g, '/');
      const ext = path.extname(entry.name).toLowerCase();
      let category = 'Допоміжні файли';
      let language = 'text';
      if (ext === '.sql') {
        category = 'SQL Схеми (PostgreSQL)';
        language = 'sql';
      } else if (relPath.startsWith('spark/')) {
        category = 'PySpark ETL';
        language = 'python';
      } else if (relPath.startsWith('scripts/')) {
        category = 'Python Інгест та Генератор';
        language = 'python';
      } else if (relPath.startsWith('orchestration/')) {
        category = 'Оркестрація Batch (Airflow / Bash)';
        language = ext === '.py' ? 'python' : 'bash';
      } else if (ext === '.yaml' || ext === '.yml') {
        category = 'Конфігурація';
        language = 'yaml';
      } else if (ext === '.csv' || ext === '.json') {
        category = 'Сирі вхідні дані';
        language = ext === '.json' ? 'json' : 'csv';
      } else if (ext === '.md') {
        category = 'Документація';
        language = 'markdown';
      }
      const content = fs.readFileSync(fullPath, 'utf-8');
      results.push({
        path: relPath,
        name: entry.name,
        category,
        language,
        content,
      });
    }
  }
  return results.sort((a, b) => a.path.localeCompare(b.path));
}

async function startServer() {
  const app = express();
  app.use(express.json());

  const engine = new TransportWarehouseEngine(RAW_DIR);

  app.get('/api/warehouse', (_req, res) => {
    res.json(engine.getState());
  });

  app.post('/api/etl/run-batch', (req, res) => {
    try {
      const { batchDate, demandMultiplier, injectDirtyRows } = req.body as {
        batchDate?: string;
        demandMultiplier?: number;
        injectDirtyRows?: boolean;
      };
      if (!batchDate || !/^\d{4}-\d{2}-\d{2}$/.test(batchDate)) {
        res.status(400).json({ error: 'Некоректний формат дати. Використовуйте YYYY-MM-DD.' });
        return;
      }
      const mult = typeof demandMultiplier === 'number' && demandMultiplier > 0.2 && demandMultiplier <= 2.5
        ? demandMultiplier
        : 1.0;
      const updated = engine.runSimulatedIncrementalBatch(batchDate, mult, injectDirtyRows !== false);
      res.json(updated);
    } catch (err) {
      res.status(500).json({ error: err instanceof Error ? err.message : 'ETL execution failed' });
    }
  });

  app.post('/api/etl/reset', (_req, res) => {
    res.json(engine.reset());
  });

  app.get('/api/lab/files', (_req, res) => {
    try {
      const files = collectLabFiles(LAB_DIR, LAB_DIR);
      res.json({ files });
    } catch (err) {
      res.status(500).json({ error: err instanceof Error ? err.message : 'Failed to list lab files' });
    }
  });

  app.get('/api/lab/download-zip', async (_req, res) => {
    try {
      const zip = new JSZip();
      const files = collectLabFiles(LAB_DIR, LAB_DIR);
      for (const file of files) {
        zip.file(`lab3_var8_transport_etl/${file.path}`, file.content);
      }
      const buffer = await zip.generateAsync({ type: 'nodebuffer', compression: 'DEFLATE' });
      res.setHeader('Content-Type', 'application/zip');
      res.setHeader('Content-Disposition', 'attachment; filename="lab3_var8_transport_etl.zip"');
      res.send(buffer);
    } catch (err) {
      res.status(500).json({ error: err instanceof Error ? err.message : 'ZIP generation failed' });
    }
  });

  if (process.env.NODE_ENV !== 'production') {
    const vite = await createViteServer({
      server: { middlewareMode: true },
      appType: 'spa',
    });
    app.use(vite.middlewares);
  } else {
    const distDir = path.resolve(process.cwd(), 'dist');
    app.use(express.static(distDir));
    app.get('*', (_req, res) => {
      res.sendFile(path.join(distDir, 'index.html'));
    });
  }

  app.listen(PORT, '0.0.0.0', () => {
    console.log(`Server listening on http://0.0.0.0:${PORT}`);
  });
}

startServer();
