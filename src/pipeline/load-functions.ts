import path from 'node:path';
import { fileURLToPath } from 'node:url';
import type { Transformer, TransformerModule } from './transformer.js';

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const FUNCTIONS_DIR = path.resolve(__dirname, '../functions');

/**
 * Dynamically imports each step module from src/functions/ in the order
 * specified by PIPELINE_STEPS.  Throws at startup if any step name cannot be
 * resolved so that misconfigured deployments fail immediately.
 */
export async function loadTransformers(steps: string[]): Promise<Transformer[]> {
  if (steps.length === 0) {
    throw new Error('PIPELINE_STEPS must not be empty');
  }

  const transformers: Transformer[] = [];

  for (const step of steps) {
    const modulePath = path.join(FUNCTIONS_DIR, `${step}.js`);
    let mod: TransformerModule;

    try {
      // Dynamic import resolves at runtime – allows hot-swapping build artifacts
      // without touching source code.
      mod = (await import(modulePath)) as TransformerModule;
    } catch {
      throw new Error(
        `Pipeline step "${step}" could not be loaded from ${modulePath}. ` +
          `Ensure a file named "${step}.ts" exists in src/functions/.`,
      );
    }

    if (typeof mod.default !== 'function') {
      throw new Error(
        `Pipeline step "${step}" must export a default function (Transformer). ` +
          `Received: ${typeof mod.default}`,
      );
    }

    transformers.push(mod.default);
  }

  return transformers;
}
