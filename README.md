<h1>
  <picture>
    <source media="(prefers-color-scheme: light)" srcset="assets/perspecta-light.svg" />
    <img src="assets/perspecta.svg" alt="Perspecta logo" width="20" valign="middle" />
  </picture>
  Perspecta DICOM Viewer
</h1>
<p align="center">
  <picture>
    <source media="(prefers-color-scheme: light)" srcset="assets/perspecta-wordmark-light.svg" />
    <img src="assets/perspecta-wordmark.svg" alt="Perspecta" width="512" />
  </picture>
</p>
<p align="center">
  <a href="https://github.com/timcogan/perspecta/actions/workflows/ci.yml"><img alt="Tests" src="https://img.shields.io/github/actions/workflow/status/timcogan/perspecta/ci.yml?label=tests&style=for-the-badge" /></a>
  <a href="https://www.rust-lang.org/"><img alt="MSRV 1.73" src="https://img.shields.io/badge/MSRV-1.73-f39c12?logo=rust&logoColor=white&style=for-the-badge" /></a>
  <a href="LICENSE"><img alt="License" src="https://img.shields.io/github/license/timcogan/perspecta?color=0ea5e9&style=for-the-badge" /></a>
  <a href="https://github.com/timcogan/perspecta/releases"><img alt="Release" src="https://img.shields.io/github/v/release/timcogan/perspecta?display_name=tag&color=0ea5e9&style=for-the-badge" /></a>
  <a href="https://perspecta.cogan.dev/"><img alt="Website" src="https://img.shields.io/badge/Website-perspecta.cogan.dev-0ea5e9?style=for-the-badge" /></a>
</p>

Perspecta DICOM Viewer is an open-source Rust DICOM viewer (`egui`/`eframe`) available as a native desktop application and a local-only browser technical preview. It focuses on fast loading, responsive interaction, DICOMweb launch, mammography layouts, GSPS/SR/Parametric Map overlays, and simple integration from external systems.

Want to try Perspecta without installing it? [Open the browser demo](https://perspecta.cogan.dev/demo/)—your selected DICOM files are processed locally and are not uploaded. The demo is a technical preview and is not for diagnostic use.

## Highlights

- Open local DICOM files from common suffixes (`.dcm`, `.dicom`, case-insensitive) or extensionless Part 10 files.
- Open grouped mammography layouts from 2 up to 8 images (`1x2`, `1x3`, `2x2`, `2x4`) with consistent viewport ordering.
- Decode DICOM `PixelData` through `dicom-pixeldata` (including encapsulated data).
- JPEG 2000 support by default via `openjp2`; optional JPEG-LS support via the `jpeg_ls` feature and `charls`.
- Real-time window/level controls for grayscale workflows.
- Multi-frame cine playback (`C` by default, configurable in Settings, or UI control).
- GSPS (Grayscale Softcopy Presentation State) overlay support with manual toggle (`G` by default, configurable in Settings, and off by default).
- Mammography CAD SR overlay support on matching images when the SR provides vector marks, with short finding text rendered alongside visible geometry.
- DICOM Parametric Map support for local files, including heatmap overlay on matching source images and standalone opening when no explicit source match is present.
- Structured Report (SR) DICOM support with a dedicated text/document view.
- Live distance measurement with DICOM pixel spacing support when available (`mm`, fallback to `px`).
- Mouse-wheel zoom + drag pan in single-image and multi-view (`1x2` / `1x3` / `2x2` / `2x4`) mammo views.
- Typical DICOM mouse conventions (single modifier): `Shift + wheel` for frame navigation and `Shift + drag` for window/level in multi-view layouts.
- Metadata side panel for quick inspection. Open **View all fields** (`V` by default) to search the active object's metadata by keyword, tag, VR, or value, including fields inside sequences.
- Launch through a custom URL scheme (`perspecta://...`).
- Launch directly from DICOMweb (study/series/instance aware).

## Getting Started

### Prerequisites

- Rust toolchain (stable)
- Platform graphics support compatible with `eframe` (OpenGL stack available)
- Optional on Linux: `xdg-utils` for URL scheme registration

### Run

```bash
cargo run --release
```

Enable JPEG-LS decoding explicitly when you need it:

```bash
cargo run --release --features jpeg_ls
```

You can also use Make targets:

```bash
make run
make run-release
```

## Opening Studies

### Inspect a Local File from the CLI

Use `inspect` to get a technical summary without a window or pixel decoding:

```bash
perspecta --version
perspecta inspect example-data/image.dcm
perspecta inspect --help
```

The command reads the complete file into memory and writes a technical summary as JSON.
It excludes patient fields, instance identifiers, file paths, and free-text descriptions.
It does not modify the file or validate the complete DICOM object.

See the [CLI contract](website/content/docs/launch-options.md#cli-inspection) for field types, error codes, and file-name handling.

Agents with terminal access can use the [Perspecta skill](skills/perspecta/SKILL.md).
Copy the `skills/perspecta` directory into a skill location supported by your agent.
The skill requires a native Perspecta executable on `PATH` with `--version` and `inspect` support.

### Export a PNG from the CLI

Use `render` to export one stored DICOM frame without a window:

```bash
perspecta render --output-file preview.png --frame 1 -- example-data/image.dcm
perspecta render --max-dimension 2048 --window-center 40 --window-width 400 -- example-data/image.dcm > windowed-preview.png
```

The default frame is `1`. Frame numbers follow stored DICOM order, which can differ from the viewer's display order.
The command uses the same file size limit as `inspect` and writes errors as JSON to standard error.
It supports 8-bit and 16-bit monochrome and RGB images, with the existing pixel decoders and render functions.

`--output-file` saves a complete PNG to a new file and refuses to overwrite an existing destination.
Without this option, PNG bytes go to standard output.
Use `--window-center` and `--window-width` together to set monochrome contrast, or `--max-dimension` to reduce the preview size.

`--max-pixels` limits declared pixels per frame before decoding, with a default of 192,000,000.
This is not a hard memory limit. Resizing happens after decoding.

The PNG contains no added DICOM metadata or overlays. Pixels can still contain identifying text, so export does not anonymize the image.
See [PNG export](website/content/docs/launch-options.md#cli-png-export) for defaults, limits, and errors.

### 1. Local Files (CLI)

```bash
cargo run -- "example-data/image.dcm"
cargo run -- "example-data/RCC.dcm" "example-data/LCC.dcm"
cargo run -- "example-data/RCC.dcm" "example-data/RMLO.dcm" "example-data/LMLO.dcm"
cargo run -- "example-data/RCC.dcm" "example-data/LCC.dcm" "example-data/RMLO.dcm" "example-data/LMLO.dcm"
cargo run -- "example-data/current-RCC.dcm" "example-data/current-LCC.dcm" "example-data/current-RMLO.dcm" "example-data/current-LMLO.dcm" "example-data/prior-RCC.dcm" "example-data/prior-LCC.dcm" "example-data/prior-RMLO.dcm" "example-data/prior-LMLO.dcm"
```

- `1` file: opens the standard single-image view.
- `2` files: opens the mammography `1x2` layout.
- `3` files: opens the mammography `1x3` layout.
- `4` files: opens the mammography `2x2` layout.
- `8` files: opens the mammography comparison `2x4` layout (current row + prior row).
- The UI file picker accepts `.dcm` and `.dicom` suffixes case-insensitively, plus extensionless Part 10 files with a `DICM` prefix.
- GSPS and matching Parametric Map DICOM files can be included in the same selection, including grouped launch inputs; they act as supplementary overlays and do not count as display slots.
- Structured Report (SR) DICOM files can be opened directly in a single-document view.
- If images and SR objects are selected together, Perspecta opens the images first and adds each SR as a separate history entry.
- Parametric Maps attach as overlays only when they contain explicit source-image references to the selected image. Otherwise they open as standalone history entries.

### 2. Custom URL Scheme (`perspecta://`)

```text
perspecta://open?path=example-data%2Fimage.dcm
perspecta://open?path=example-data%2FRCC.dcm&path=example-data%2FLCC.dcm&path=example-data%2FRMLO.dcm&path=example-data%2FLMLO.dcm
perspecta://open?group=example-data%2FRCC.dcm|example-data%2FLCC.dcm|example-data%2FRMLO.dcm|example-data%2FLMLO.dcm&group=example-data%2Freport.dcm&open_group=0
perspecta://open?group=example-data%2Fcurrent-RCC.dcm|example-data%2Fcurrent-LCC.dcm|example-data%2Fcurrent-RMLO.dcm|example-data%2Fcurrent-LMLO.dcm|example-data%2Fprior-RCC.dcm|example-data%2Fprior-LCC.dcm|example-data%2Fprior-RMLO.dcm|example-data%2Fprior-LMLO.dcm
perspecta://open?dicomweb=http%3A%2F%2Flocalhost%3A8042%2Fdicom-web&study=<StudyInstanceUID>&series=<SeriesInstanceUID>
perspecta://open?dicomweb=http%3A%2F%2Flocalhost%3A8042&study=<StudyInstanceUID>&user=<username>&password=<password>
```

### 3. Launch Parameter Reference

| Parameter | Purpose |
| --- | --- |
| `path`, `file` | Add one local file path |
| `paths`, `files` | Add multiple local file paths (comma- or pipe-separated) |
| `group` | Add one local preload group; after filtering supplementary GSPS/SR/Parametric Map objects, each group must resolve to `1`, `2`, `3`, `4`, or `8` displayable items |
| `groups` | Add multiple local preload groups separated by `;` |
| `open_group` | Select which preloaded group opens first (default `0`) |
| `dicomweb` | DICOMweb base URL (or full URL containing study/series/instance path segments) |
| `study` | StudyInstanceUID (required for DICOMweb launch) |
| `series` | SeriesInstanceUID (optional) |
| `instance` | SOPInstanceUID (optional) |
| `group_series` | DICOMweb grouped preload by series UID lists; each group must resolve to `1`, `2`, `3`, `4`, or `8` displayable items, while supplementary GSPS/SR objects do not count toward that total |
| `user`, `password` | Optional HTTP basic auth credentials (must be provided together) |
| `auth` | Alternative auth format: `username:password` (percent-encoded) |

Notes:

- URL values should be percent-encoded.
- If `dicomweb` is provided as a server root (for example `http://localhost:8042`), Perspecta normalizes it to `/dicom-web`.
- Grouped mammography launch supports up to `8` images (`2x4` comparison layout).
- You cannot mix local grouped launch (`group=...`) with DICOMweb launch in the same URI.

## Web Integration Example

```js
const dicomwebBase = "http://localhost:8042/dicom-web";
const studyUID = "<StudyInstanceUID>";
const seriesUID = "<SeriesInstanceUID>";

const uri = `perspecta://open?dicomweb=${encodeURIComponent(
  dicomwebBase
)}&study=${encodeURIComponent(studyUID)}&series=${encodeURIComponent(seriesUID)}`;

window.location.href = uri;
```

## Linux: Register `perspecta://` Handler

```bash
cargo build --release
make install-protocol-linux
```

This writes a desktop entry under `~/.local/share/applications`.

## Keyboard Shortcuts

The single-key shortcuts below are defaults. Change or individually reset them in **Settings**, or use **Reset all** to restore the shortcuts, secondary color, and visible metadata field selection. Reserved navigation and close shortcuts cannot be reassigned.

While typing in the metadata search box, single-key shortcuts pause. Search ignores case and updates as you type. Select **Clear** to show all fields again.

- `C` (default): toggle cine mode
- `G` (default): toggle image overlay (GSPS, Mammography CAD SR marks, or a matching Parametric Map, when available)
- `N` (default): jump to the next image/frame with an overlay
- `V` (default): open or close the full metadata field popup for the active object
- `Esc`: exit live measurement mode; if no measurement is active, close the full metadata popup
- `Tab`: next history item
- `Shift+Tab`: previous history item
- `Cmd/Ctrl+W`: close the active study/group; if the window is already empty, close the window
- `Cmd/Ctrl+Shift+W`: close the window

## Mouse Controls

- Hover + mouse wheel: zoom in/out (single-image and `1x2` / `1x3` / `2x2` / `2x4` mammo viewports)
- `Shift` + mouse wheel: previous/next frame (multi-frame images)
- `Shift` + drag (monochrome images): adjust window/level
- Click + drag: pan when zoomed in
- Right click inside the image: start or reset a live distance measurement anchor
- Move the mouse: update the live measurement endpoint without holding a button
- Left click: clear the live measurement
- Double click: reset zoom/pan for the active viewport

## Development

Common commands:

```bash
make check
make test
make fmt-check
make clippy
```

For contribution expectations and pull request guidance, see
[`CONTRIBUTING.md`](CONTRIBUTING.md).

Optional live-reload workflow:

```bash
make install-watch
make dev
```

## Project Layout

- `src/main.rs`: thin native executable entry point
- `src/lib.rs`: shared crate composition and native/browser bootstrap
- `src/app.rs`: UI, state management, interactions, history/cine workflow
- `src/dicom.rs`: DICOM parsing and pixel extraction
- `src/dicomweb.rs`: DICOMweb metadata/download bridge
- `src/renderer.rs`: grayscale and RGB rendering paths
- `src/launch.rs`: CLI + `perspecta://` parser
- `tools/benchmark`: end-to-end benchmark tools and synthetic DICOM helpers
- `scripts/register-protocol-linux.sh`: Linux URL scheme registration helper

## Current Limitations

- Some compressed transfer syntaxes still depend on codec availability at build time.
- DICOMweb launch does not currently attach or open Parametric Map objects; Parametric Map support is for local files.
- Navigation is limited to loaded history entries; Perspecta does not yet build a hierarchical study/series index.
- No MPR or advanced annotation workflow yet.

## Roadmap

1. Broader transfer syntax and codec coverage.
2. Stronger study/series navigation and indexing.
3. Background decode + smarter cache strategy for large studies.
4. Expanded clinical tools (VOI LUT workflows, richer measurements, annotations).
5. More reader productivity controls and presets.

## Citation

If you use Perspecta in your research, please consider citing the associated engrXiv preprint:

Cogan, T. C. (2026). _Perspecta: A Minimalist, Launch-Driven Desktop DICOM Viewer for Targeted Review_. engrXiv. https://engrxiv.org/preprint/view/7224

Citation metadata is available in [`CITATION.cff`](CITATION.cff).

## License

MIT License. See `LICENSE`.
