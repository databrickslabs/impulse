# Impulse Documentation

This directory contains the documentation site for Impulse, built with [Docusaurus 3](https://docusaurus.io/).

## Prerequisites

- **Node.js**: Version 20.0 or higher
- **npm**: Comes bundled with Node.js

## Quick Start

### 1. Install Dependencies

```bash
npm install
```

### 2. Start Development Server

For development with hot reloading:

```bash
npm run docusaurus start
```

**Note**: The default `npm start` script builds and serves the production version. For development, use the command above.

Keep in mind the search functionallity is only working with ```bash npm start```.

### 3. View Documentation

Open your browser and navigate to:
```
http://localhost:3000
```

The site will automatically reload when you make changes to the source files.

## API Reference

The pages under `docs/references/api/` are generated from the NumPy-style docstrings in `src/`
(modules listed in `pydoc-markdown.yml`, rendered by `numpy_docstrings.py`). Do not edit them by
hand; after changing a docstring, run `make update-api-docs` from the repository root and commit
the result. Generation fails when a docstring loses content in rendering, and CI fails when the
committed pages differ from the generated ones.
