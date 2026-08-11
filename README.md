# Azure Databricks Structured Streaming Medallion

Caso práctico: Event Hubs como ingesta, Databricks Structured Streaming como motor y Delta Lake Bronze/Silver/Gold como arquitectura Medallion, con consumo en Power BI.

## Arquitectura

```mermaid
flowchart LR
  SRC[Streaming sources / weather JSON] --> EH[Azure Event Hubs]
  EH --> DBX[Azure Databricks Structured Streaming]
  DBX --> B[(Delta Bronze)]
  B --> S[(Delta Silver)]
  S --> G[(Delta Gold)]
  G --> PBI[Power BI]

```

## Qué incluye este repositorio

- Código y configuraciones versionables para reproducir el ejercicio.
- Datos de ejemplo cuando el material no incluía el dataset original.
- Checklist de ejecución y evidencias para documentar el laboratorio.
- Variables sensibles fuera del repositorio mediante `.env`/parámetros.

## Alcance

Este repositorio prepara la implementación, pero los recursos cloud deben crearse/ejecutarse en tu propia cuenta y pueden generar costos.



## Fuente académica

`6_(1).pdf` — Caso Práctico: Procesamiento en Streaming (CIIP LATAM).

> No se incluyen los PDFs/PPTX del curso. El código de este repositorio es una implementación propia basada en los requerimientos del material proporcionado.

## Evidencias sugeridas para la entrega

Consulta `evidence/README.md` y agrega allí tus capturas antes de entregar o publicar.
