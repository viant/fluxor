import {defineConfig} from 'vite';
import react from '@vitejs/plugin-react';

export default defineConfig(({mode}) => ({
  build: mode === 'e2e' ? {rollupOptions: {input: ['index.html', 'test/inbox.html']}} : {},
  plugins: [react()],
  resolve: {dedupe: ['react', 'react-dom', '@preact/signals-react', '@blueprintjs/core']},
}));
