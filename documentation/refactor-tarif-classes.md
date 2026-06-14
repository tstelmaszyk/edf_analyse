# Refactor : une classe par option tarifaire

## Contexte

Aujourd'hui `src/edf_tempo/simulation.py` expose des fonctions libres : `simulate_base`, `simulate_tempo`, `subscription_cost`, `compute_subscriptions`. L'option **HP/HC est absente** (ses prix existent dans `TarifRates` mais aucune fonction ne les exploite), et le calcul énergie / abonnement / total est éparpillé entre `simulation.py` et `__main__.py`.

L'objectif est de regrouper, pour chaque option tarifaire (Base, HP/HC, Tempo), **toute la logique de calcul à partir de la consommation réelle** dans une classe dédiée : prix unitaires, coût énergie, abonnement au prorata, total, résumé affichable. `__main__.py` devient un simple orchestrateur qui itère sur les simulateurs.

Décisions confirmées avec l'utilisateur :
- Chaque classe encapsule **énergie + abonnement + total + summary**.
- Chaque classe **possède son propre DataFrame** au pas 30 min (attribut `detail`) contenant la conso + les colonnes spécifiques à son option (prix, coût, période, couleur le cas échéant). Cela permet d'inspecter individuellement le détail d'un tarif sans que les autres polluent ses colonnes.
- `TarifRates` reste une dataclass plate — pas de découpage par option.

## Approche

### 1. Nouvelle abstraction `TarifSimulator` (classe abstraite)

Fichier : `src/edf_tempo/simulation.py` (refacto en place).

Interface :

```python
class TarifSimulator(ABC):
    name: ClassVar[str]               # "Base" | "HP/HC" | "Tempo"
    cost_column: ClassVar[str]        # "simu_base" | "simu_hphc" | "simu_tempo"
    price_column: ClassVar[str]       # "base_price" | "hphc_price" | "tempo_price"

    def __init__(self, tarifs: TarifRates):
        self.tarifs = tarifs
        self.detail: pd.DataFrame | None = None   # DataFrame 30 min propre à cette option

    def run(self, consumption: pd.DataFrame) -> pd.DataFrame:
        """Calcule le DataFrame 30 min de l'option, le stocke dans self.detail, et le renvoie."""
        out = consumption.copy()
        out["power_kwh"] = out["power_w"] / 1000.0 / 2.0
        self.detail = self._compute(out)
        return self.detail

    @abstractmethod
    def _compute(self, df: pd.DataFrame) -> pd.DataFrame: ...

    @abstractmethod
    def _monthly_subscription(self) -> float: ...

    # Méthodes concrètes — opèrent sur self.detail (lèvent si run() pas encore appelé)
    def energy_cost(self) -> float: ...
    def subscription_cost(self) -> float: ...
    def total(self) -> float: ...
    def summary(self) -> dict[str, float | str]:
        return {"name": self.name, "energie": ..., "abonnement": ..., "total": ...}
```

Chaque simulateur travaille **indépendamment** sur la conso d'entrée : pas de chaînage, donc pas de risque de collision de colonnes entre options. `self.detail` contient l'intégralité du détail 30 min spécifique à l'option (datetime, power_w, power_kwh, nature, + colonnes propres à l'option).

### 2. Trois sous-classes concrètes

Chaque sous-classe produit son propre `self.detail` 30 min, avec systématiquement les colonnes d'entrée (`datetime`, `power_w`, `nature`, `power_kwh`) **plus** ses colonnes propres.

**`BaseSimulator`** — `cost_column = "simu_base"`, `price_column = "base_price"`
- `_compute` : ajoute `base_price` (constante) + `simu_base = power_kwh × base_price_kwh`.
- Colonnes propres dans `detail` : `base_price`, `simu_base`.
- `_monthly_subscription` : `tarifs.base_subscription_month`.

**`HPHCSimulator`** — `cost_column = "simu_hphc"`, `price_column = "hphc_price"` *(nouveau)*
- `_compute` : ajoute `period` (via `classify_period`), `hphc_price` (HP ou HC), puis `simu_hphc`.
- Colonnes propres dans `detail` : `period`, `hphc_price`, `simu_hphc`.
- `_monthly_subscription` : `tarifs.hphc_subscription_month`.

**`TempoSimulator`** — `cost_column = "simu_tempo"`, `price_column = "tempo_price"`
- Reçoit `calendar: CalendarDict` en plus de `tarifs` via le constructeur (seul simulateur qui en a besoin).
- `_compute` : ajoute `period`, `color` (depuis le calendrier, `NF` si hors plage), `tempo_price` (`NaN` si `NF`), puis `simu_tempo`.
- Colonnes propres dans `detail` : `period`, `color`, `tempo_price`, `simu_tempo`.
- `_monthly_subscription` : `tarifs.tempo_subscription_month`.

### 3. Helpers conservés / partagés

Restent en haut de `simulation.py`, réutilisés par les classes :
- `classify_period(t, hp_start, hp_end)` — déjà OK.
- `subscription_cost(df, monthly_price)` — déjà OK, sert d'implémentation interne pour `TarifSimulator.subscription_cost`.
- `UNKNOWN_COLOR = "NF"`.

À **supprimer** (remplacées par les classes) : `annotate`, `simulate_base`, `simulate_tempo`, `run_full_simulation`, `compute_subscriptions`.

### 4. Orchestration dans `__main__.py`

```python
simulators: list[TarifSimulator] = [
    BaseSimulator(tarifs),
    HPHCSimulator(tarifs),
    TempoSimulator(tarifs, calendar),
]

# Chaque simulateur produit son DataFrame 30 min indépendamment.
for sim in simulators:
    sim.run(consumption)

# Pour le CSV de sortie : on fusionne les colonnes propres de chaque option
# sur le DataFrame initial (jointure sur `datetime`).
enriched = consumption.copy()
for sim in simulators:
    own_cols = [c for c in sim.detail.columns if c not in consumption.columns]
    enriched = enriched.join(sim.detail[own_cols])
enriched.to_csv(args.output_csv, index=False, sep=";", decimal=",")

# Récap : 3 lignes (Base / HP/HC / Tempo).
print(f"{'':14}{'Énergie':>12}{'Abonnement':>12}{'TOTAL':>12}")
for sim in simulators:
    s = sim.summary()
    print(f"{s['name']:14}{s['energie']:>12.2f}{s['abonnement']:>12.2f}{s['total']:>12.2f}")
```

Bénéfice immédiat : HP/HC apparaît dans le récap et dans le CSV de sortie alors qu'il en était totalement absent. Et `base_sim.detail`, `hphc_sim.detail`, `tempo_sim.detail` sont individuellement inspectables (utile en notebook / tests).

### 5. Tests

`tests/test_simulation.py` est entièrement réécrit autour des nouvelles classes (mêmes scénarios, API différente) :
- `test_base_simulator_uses_flat_rate`
- `test_hphc_simulator_splits_hp_hc` *(nouveau)*
- `test_tempo_simulator_uses_color_and_period`
- `test_tempo_simulator_marks_dates_outside_calendar_as_nan`
- `test_run_stores_detail_dataframe_with_30min_rows` (vérifie que `sim.detail` a bien autant de lignes que l'entrée et contient `power_kwh` + les colonnes propres)
- `test_summary_returns_energy_subscription_total`
- `test_subscription_cost_*` et `test_classify_period_boundaries` restent quasi inchangés (helpers conservés).

`conftest.py` : la fixture `tarifs` reste, on ajoute éventuellement une fixture `simulators` qui instancie les 3 classes.

## Fichiers impactés

| Fichier | Action |
|---|---|
| `src/edf_tempo/simulation.py` | Refacto majeure : ajoute `TarifSimulator` + 3 sous-classes, conserve `classify_period` / `subscription_cost` / `UNKNOWN_COLOR`, supprime les anciennes fonctions de simulation. |
| `src/edf_tempo/__main__.py` | Remplace `run_full_simulation` + `compute_subscriptions` par l'itération sur la liste de simulateurs ; affichage récap mis à jour (3 lignes au lieu de 2). |
| `src/edf_tempo/__init__.py` | Exporte les nouvelles classes si pertinent. |
| `tests/test_simulation.py` | Réécriture autour des classes ; tests d'abonnement et de `classify_period` conservés tels quels. |
| `tests/conftest.py` | Inchangé ou ajout d'une fixture de simulateurs. |
| `analyse/CLAUDE.md` | Mise à jour de la section *Architecture* (table des modules) et du *Data flow*. |

`tarifs.py`, `api.py`, `calendar_loader.py`, `csv_parser.py` : **inchangés**.

## Vérification end-to-end

1. `cd analyse && pytest` — les 21 tests existants (moins ceux des fonctions supprimées, plus les nouveaux) passent.
2. Lancer la CLI sur un CSV réel : `python -m edf_tempo Conso.xlsx_export.csv out.csv` et vérifier :
   - Présence des colonnes `simu_base`, `simu_hphc`, `simu_tempo` dans `out.csv`.
   - Le récap stdout affiche 3 lignes (Base / HP/HC / Tempo) avec Énergie / Abonnement / TOTAL.
   - Les totaux Base et Tempo correspondent (à l'euro près) à ceux produits par la version actuelle, sur le même CSV.
3. Sanity check manuel : sur une journée BLUE, somme(`simu_tempo`) ≈ somme(`power_kwh` × prix BLUE HP ou HC) ; sur un jour RED, le prix HP doit être `tempo_red_hp_kwh` (très élevé).
