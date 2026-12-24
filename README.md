# panoone.mapillary

Mapillary street-level imagery. Configure your own access token in PanoOne.

For [PanoOne](https://github.com/fanrj3/PanoOne) 0.7.0. This source ships with the desktop application. Use the built-in copy for legacy project compatibility.

To install the v0.1.0 release, enter `github:the-bluespace/panoone.mapillary@v0.1.0` on the Plugins page.
The release contains a portable `.panoplugin` and its SHA-256 checksum. These packages are not publisher-signed.

## Download settings

Starting with plugin version 0.1.1, `contributes.sources[].acquireSettings` points to
[download-settings.json](plugin/download-settings.json). In manual mode, set `imageSize`
to one of the strings `"256"`, `"1024"`, `"2048"` or `"original"`. The default is
`"2048"`. This selects the source image before any output resizing. Automatic mode
chooses from the variants available for each record.

For both project and ID downloads, pass the size in `acquireSettings.plugin.imageSize`.
The [image plan](plugin/image-plan.json) reads `settings.plugin.imageSize` and accepts
`settings.imageSize` from earlier clients. Collection options remain in
[discovery-settings.json](plugin/discovery-settings.json).

## Build

With Node.js 24+ and the PanoOne 0.7.0 checkout at `../PanoOne` (install its service dependencies first):

```sh
node ../PanoOne/scripts/plugins/update-files.mjs plugin
node ../PanoOne/scripts/plugins/pack-release.mjs .
```

The source in `plugin/` is also used for application builds. Packaging stages a separate copy under a temporary directory and writes release assets to `dist/`.
