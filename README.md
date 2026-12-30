# filament-jobs-lite

A lightweight, standalone C++ job system extracted from Google Filament.

The goal is to reuse selected parts of Filament's [JobSystem](https://github.com/google/filament/blob/main/libs/utils/include/utils/JobSystem.h) without bringing in the rendering engine.

## Planned interface

- C++ namespace `fjl`
- Main class `fjl::JobSystem`
- CMake target `fjl`

## Status

Initial project setup. No Filament source files have been imported yet.
