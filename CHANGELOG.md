# Changelog

## v0.7.0

### Search DICOM metadata

Open **View all fields** or press `V` to search by keyword, tag, value representation (VR), or value. Type `spacing`, for example, to find `PixelSpacing` and `SpacingBetweenSlices`. Matching fields appear as you type, including those inside nested sequences.

- Searches ignore case. Matching sequences open automatically and keep their original item numbers.
- Single-key shortcuts pause while you type. Select **Clear** to see all fields again. Closing the panel or switching objects also clears the search.

### Fixes

- Reset buttons for Center, Width, and other controls now draw their arrows directly, so missing font glyphs no longer show up as empty squares.
