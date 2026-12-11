# 📐 Auditoría Estadística Descriptiva, Inferencial, Multivariante y Análisis de Sensibilidad (Parámetros Odysseus)

**Lead Architect:** Guillén Concepción — *Senior Data Scientist & MLOps Engineer*  
**Proyecto:** `finnhub-realtime-market-pipeline`  
**Referencia Metodológica:** *Odysseus Statistical Artifact & Multivariate Playbook* (`alpha = 0.05`, `alpha_mahalanobis = 0.001`, `IQR * 1.5`, `|gamma_1| > 1.0`, `VIF >= 10`, `PSI [0.10, 0.25]`, `CQR 95%`, `B = 1,000` bootstrap resamples)  
**Artefacto Auditado:** `artifacts/odysseus_statistical_audit.json` ($N = 2,130$ barras 1m; Train = $1,596$, Test = $534$, Duplicados = $0$, Faltantes = $0.0\%$)

---

## 1. Parámetros Canónicos Aplicados (Odysseus Framework)

| Parámetro Odysseus | Valor | Regla de Decisión Operativa |
| :--- | :---: | :--- |
| `alpha` (Significancia Inferencial) | `0.05` | Rechazo $H_0$ en Shapiro-Wilk, Mann-Whitney, Kruskal-Wallis, Box's M y Ljung-Box |
| `alpha_mahalanobis` | `0.001` | Outlier multivariante extremo si $D_M^2 > \chi^2_{0.999}(p=6) = 22.458$ |
| `iqr_multiplier` (Tukey) | `1.5` | Cercos univariados $[Q_1 - 1.5\cdot\text{IQR},\; Q_3 + 1.5\cdot\text{IQR}]$ |
| `skewness_robust_threshold` | `1.0` | Si $\|\gamma_1\| > 1.0$, reportar **Mediana e IQR** (no media/desviación) |
| `vif_moderate` / `vif_severe` | `5.0` / `10.0` | Colinealidad severa ($\text{VIF} \ge 10$) obliga regularización Ridge o PCA |
| `kmo_adequate` / `kmo_meritorious` | `0.60` / `0.80` | Idoneidad muestral para reducción factorial/PCA |
| `psi_moderate` / `psi_critical` | `0.10` / `0.25` | Binning adaptativo $B = \min(10, \max(3, \lfloor N/25 \rfloor))$ |
| `conformal_alpha` (CQR) | `0.05` | Cobertura marginal objetivo $1 - \alpha = 95.0\%$ sin supuestos gaussianos |
| `bootstrap_resamples` | `1,000` | Intervalos de confianza no paramétricos al $95\%$ |

---

## 2. EDA y Estadística Descriptiva Univariada (Protocolo de 10 Pasos)

Todas las variables tienen $N = 2,130$, $0.0\%$ de valores faltantes y $0$ registros duplicados. Siguiendo el criterio de Odysseus ($\|\gamma_1\| > 1.0$), las variables con colas pesadas requieren **Mediana e IQR**:

| Variable | Media | Std | Mediana | IQR | Asimetría ($\gamma_1$) | Curtosis Exc. ($\gamma_2$) | Outliers Tukey | Outliers $\|z\|>3$ | Shapiro $p$ | Regla Robusta |
| :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| `abs_log_return_1m` | `0.009813` | `0.014386` | `0.000648` | `0.020249` | **`1.447`** | `1.690` | `41` | `34` | `1.47e-51` | **Sí (Mediana/IQR)** |
| `range_pct` | `0.010080` | `0.014419` | `0.000822` | `0.021011` | **`1.344`** | `1.065` | `33` | `33` | `5.23e-52` | **Sí (Mediana/IQR)** |
| `vwap_deviation_pct` | `0.000123` | `0.007270` | `0.000004` | `0.000693` | `0.022` | `4.383` | `698` | `46` | `< 1e-30` | No (leptocúrtica) |
| `realized_vol_5m` | `0.013507` | `0.007867` | `0.013191` | `0.009483` | `0.281` | `0.052` | `22` | `5` | `< 1e-18` | No |
| `rsi_14` | `51.3956` | `17.4422` | `51.0708` | `23.2118` | `-0.160` | `0.357` | `44` | `0` | `6.77e-08` | No |
| `return_lag_1` | `0.000422` | `0.017394` | `-0.000012` | `0.001291` | `0.005` | `2.447` | `752` | `35` | `3.51e-42` | No (leptocúrtica) |
| `target_future_vol_5m` | `0.013570` | `0.007824` | `0.013208` | `0.009325` | `0.287` | `0.079` | `28` | `5` | `8.65e-20` | No |

> **Clasificación Outlier (*Error vs. Signal*):** Los valores extremos detectados (`tukey_outliers` y `z3_outliers`) coinciden con eventos `ANOMALY_BURST` inyectados por el proceso jump-diffusion; representan **señal real de riesgo de microestructura**, por lo que no se eliminan ni winsorizan antes de detectar anomalías.

![Distribución de Retornos y Volatilidad Equities vs Crypto](figures/01_eda_distributions.png)

---

## 3. Diagnósticos Multivariantes (Odysseus Multivariate Engine)

| Prueba Multivariante | Estadístico Observado | Umbral / Valor Crítico | $p$-valor | Decisión Técnica |
| :--- | :---: | :---: | :---: | :--- |
| **Normalidad de Mardia (Asimetría $b_{1,p}$)** | `33.324` | $p > 0.05$ | `0.0` | **Rechazada ($H_1$):** colas asimétricas multivariantes |
| **Normalidad de Mardia (Curtosis $b_{2,p}$)** | `115.093` ($z=158.016$) | $p > 0.05$ | `0.0` | **Rechazada ($H_1$):** fuerte leptocurtosis; usar métodos no paramétricos |
| **Mahalanobis ($D_M^2 > \chi^2_{0.999}(6)$)** | `117` outliers (`5.49%`) | $\chi^2_{0.999}(6) = 22.458$ | `< 0.001` | Coincide con la tasa real de eventos extremos multifuente |
| **Esfericidad de Bartlett** | $\chi^2 = 12,488.65$ ($df=15$) | $p < 0.05$ | `0.0` | Intercorrelación altamente significativa; apto para PCA |
| **Índice KMO Global** | **`0.8046`** | $\ge 0.80$ (*Meritorio*) | — | Excelente adecuación muestral factorial |
| **PCA (Regla de Kaiser $\lambda > 1.0$)** | $\lambda_1=3.5954, \lambda_2=1.0049$ | $\lambda_k > 1.0$ | — | **2 componentes** explican el **`76.67%`** (`59.92% + 16.75%`) |
| **Test de Box's M (Equities vs Crypto)** | $M = 38.301$ ($df=21$) | $p < 0.05$ | **`0.0119`** | **Covarianzas heterogéneas** ($\boldsymbol{\Sigma}_1 \neq \boldsymbol{\Sigma}_2$); invalida LDA |

### Diagnóstico de Colinealidad ($\det(\mathbf{R}) = 0.002812$, $\kappa = 12.38$)
- **Colinealidad Severa ($\text{VIF} \ge 10$):** `range_pct` (`VIF = 26.068`) e `intra_bar_cv` (`VIF = 19.600`).
- **Colinealidad Moderada ($5 \le \text{VIF} < 10$):** `abs_log_return_1m` (`VIF = 7.383`).
- **Ortogonales ($\text{VIF} < 5$):** `vwap_deviation_pct` (`1.004`), `realized_vol_5m` (`1.349`), `volume_ratio_5m` (`2.108`).
- **Implicación directa en el modelo:** Este diagnóstico explica matemáticamente por qué **Ridge ($L_2$)** vence a los árboles sin regularización lineal en la validación walk-forward de volatilidad (`CV RMSE = 0.007763`).

![Diagnóstico Multivariante VIF y PCA](figures/02_multivariate_vif_pca.png)

---

## 4. Análisis Inferencial

1. **Contraste Equities vs. Crypto (Mann-Whitney U y Welch t-test):**
   - `abs_log_return_1m`: $U = 500,570$ ($p = 0.792$, rank-biserial $r = 0.007$).
   - `realized_vol_5m`: $U = 522,916$ ($p = 0.160$, $r = -0.037$).
   - `range_pct`: $p = 0.807$; `volume_ratio_5m`: $p = 0.927$.
   - **Lectura Toulmin (Nolan & Stoudt):** Aunque las *medianas* marginales no difieren significativamente ($p > 0.05$), **Box's M ($p = 0.0119$)** prueba que la *estructura de covarianza conjunta* sí difiere entre acciones y criptoactivos.
2. **Test de Autocorrelación de Ljung-Box ($\text{lag}=5$):**
   - Retornos brutos `log_return_1m`: $Q = 3.358$ ($p = 0.645$) $\implies$ no se rechaza independencia lineal (comportamiento *random walk*), confirmando por qué el pipeline pronostica **volatilidad y anomalías** en lugar de dirección de precios.
3. **Contraste de Regímenes sobre Volatilidad Futura (Kruskal-Wallis & ANOVA):**
   - $H = 3.332$ ($p = 0.189$, $\eta^2_H = 0.0006$); $F = 2.302$ ($p = 0.100$).
4. **Auditoría de Drift Train vs. Test (Criterio Compuesto Odysseus PSI + KS):**
   - 5 de 6 features permanecen estables ($\text{PSI} \in [0.0073, 0.0267]$, $p_{KS} > 0.10$).
   - `realized_vol_5m` activa el criterio compuesto de Odysseus: $\text{PSI} = 0.1034 \ge 0.05$ y $D_{KS} = 0.1342$ ($p_{KS} = 9.55 \times 10^{-7}$, $W_1 = 0.001307$), evidenciando cambio de régimen temporal out-of-time.

---

## 5. Análisis de Sensibilidad de las Pruebas Matemáticas y Estadísticas

### 5.1. Sensibilidad del Detector de Anomalías (Z-Score vs. Isolation Forest)
| Z-Score Threshold | Precision | Recall | F1 | FPR | \| | IForest Contamination | Precision | Recall | F1 | PR-AUC |
| :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| `1.5` | `0.2587` | `0.5415` | `0.3502` | `0.9666` | \| | `0.03` | `1.0000` | `0.0976` | `0.1778` | **`0.9813`** |
| `2.0` | `0.2938` | `0.2293` | `0.2575` | `0.3435` | \| | `0.10` | `1.0000` | `0.3463` | `0.5145` | **`0.9813`** |
| `2.5` *(Spark)* | `0.5143` | `0.0878` | `0.1500` | `0.0517` | \| | `0.20` | `0.9840` | `0.6000` | `0.7455` | **`0.9813`** |
| `3.0` *(EDA)* | `0.5000` | `0.0244` | `0.0465` | `0.0152` | \| | `0.30` | `0.9399` | `0.8390` | `0.8866` | **`0.9813`** |
| `4.0` | `0.0000` | `0.0000` | `0.0000` | `0.0000` | \| | `0.38` | `0.9027` | `0.9951` | **`0.9466`** | **`0.9813`** |

- **Bootstrap IC 95% ($B = 1,000$):**
  - Z-Score PR-AUC: **`[0.2909, 0.4043]`**
  - Isolation Forest PR-AUC: **`[0.9678, 0.9922]`** *(intervalos completamente disjuntos $\implies$ superioridad estadísticamente robusta)*.

### 5.2. Sensibilidad de Mahalanobis ($\alpha$), PSI (Bins y Choques) y CQR (Cobertura Conforme)
- **Mahalanobis $\alpha$ Sweep:** $\alpha = 0.05 \to 9.71\%$; $\alpha = 0.01 \to 7.39\%$; $\alpha = 0.005 \to 6.27\%$; **$\alpha = 0.001$ (Odysseus) $\to 4.76\%$** ($\chi^2 = 22.458$); $\alpha = 0.0001 \to 3.01\%$.
- **PSI Binning Sweep ($B \in [3, 20]$):** `PSI` en `realized_vol_5m` varía de `0.0719` ($B=3$) a `0.1034` ($B=10$) y `0.1592` ($B=20$); el binning adaptativo de Odysseus ($B=10$) evita tanto subestimación como fragmentación excesiva.
- **PSI Shock Power Curve:** Ante un choque de escala de $+15\%$ ($\times 1.15$), $\text{PSI}=0.1132$ (drift moderado); a partir de $+35\%$ ($\times 1.35$), $\text{PSI}=0.4010 \ge 0.25$ ($p_{KS}=6.86 \times 10^{-61}$) dispara alerta crítica.
- **Ridge Regularization Sweep ($\alpha \in [0.01, 500]$):** Estabilidad notable con `Test RMSE` de `0.008361` ($\alpha=1.0$) a `0.008356` ($\alpha=500.0$, IC 95% Bootstrap `[0.007900, 0.008996]`).
- **Conformal Prediction (CQR) Calibration Sweep:**

| Cobertura Objetivo ($1-\alpha$) | $Q_{\text{conf}}$ | Cobertura Empírica Out-of-Time | Ancho Medio de Banda |
| :---: | :---: | :---: | :---: |
| `80.0%` | `0.010299` | `73.41%` | `0.020598` |
| `90.0%` | `0.013110` | **`90.82%`** | `0.025749` |
| **`95.0%` *(Odysseus)*** | `0.014028` | **`94.38%`** | `0.026901` |
| `99.0%` | `0.017593` | `96.82%` | `0.030510` |

![Análisis de Sensibilidad Anomalías y Drift PSI](figures/03_sensitivity_anomaly_drift.png)
![Análisis de Sensibilidad Mahalanobis y Cobertura Conforme](figures/04_sensitivity_mahalanobis_cqr.png)

---

## 6. Síntesis Ejecutiva (Estructura Argumentativa Toulmin)

- **Claim (Afirmación):** Sustituir la detección univariada por Z-Score con Isolation Forest multivariado y modelar la volatilidad futura con Ridge + bandas conformes CQR mejora drásticamente la capacidad de alerta temprana sin comprometer la calibración estadística.
- **Data (Evidencia):** En el split cronológico out-of-time ($N=534$), Isolation Forest alcanza `PR-AUC = 0.9813` (IC 95% `[0.9678, 0.9922]`) frente a `0.3447` del Z-Score (`[0.2909, 0.4043]`); CQR al 95% logra `94.38%` de cobertura empírica sin supuestos gaussianos.
- **Warrant (Garantía Matemática):** El rechazo de normalidad multivariante de Mardia ($p=0.0$), la heterogeneidad de covarianzas de Box ($p=0.0119$) y el VIF severo en `range_pct` (`26.068`) explican el colapso del umbral Z-Score y la robustez de métodos no paramétricos + regularización $L_2$.
- **Qualification & Rebuttal (Límites):** El benchmark se ejecuta sobre trayectorias sintéticas GBM con choques `ANOMALY_BURST`; al conectar `FINNHUB_API_KEY` real en horario de mercado, las alertas PSI/KS (`realized_vol_5m`) guiarán el reentrenamiento continuo en MLflow.
