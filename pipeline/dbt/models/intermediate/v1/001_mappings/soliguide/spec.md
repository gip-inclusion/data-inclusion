# Soliguide → data·inclusion : points d'attention

Ce document accompagne [mapping.md](mapping.md), qui décrit la correspondance
actuelle des données.

Sauf mention contraire, les proportions portent sur ce qui est repris de Soliguide :
28 652 lieux et 102 811 services. En dessous de 1 %, le nombre est donné à la place
du pourcentage. Les dates sont comparées au 20 novembre 2026, date du lieu le plus
récemment modifié dans les données observées.

## Synthèse des problèmes potentiels

Chaque problème est rattaché à ce que risque de constater la personne orientée vers
un service à partir de ces données. Chaque ligne renvoie à sa section dans le détail.

L'ampleur est classée d'après la part des lieux ou des services concernés, la plus
élevée des deux : « rare » en dessous de 1 %, « peu fréquent » jusqu'à 5 %, « fréquent » jusqu'à 10 %,
« systématique » au-delà de 10 %. Les chiffres figurent dans chaque section.

La colonne « Relu » marque d'un ✅ les problèmes dont le constat et la proposition
ont été relus par une personne de l'équipe data·inclusion. Les autres sont des
constats produits automatiquement, **à confirmer**.

| Risque pour la personne orientée | Problème potentiel | Ampleur | Relu |
|---|---|---|---|
| Le service est fermé | [1. Fermeture temporaire cachant les horaires habituels](#1-fermeture-temporaire-cachant-les-horaires-habituels-) | rare | ✅ |
| | [2. Horaires temporaires cachant les horaires habituels](#2-horaires-temporaires-cachant-les-horaires-habituels-) | rare | ✅ |
| | [3. Message temporaire : contenu et dates non repris, absent des services](#3-message-temporaire-partiellement-repris-) | peu fréquent | ✅ |
| | [4. Commentaire des horaires non repris](#4-commentaire-des-horaires-non-repris-) | rare | ✅ |
| La personne n'est pas éligible | [5. Publics Soliguide sans équivalent ou traduits trop largement](#5-publics-sans-équivalent-ou-traduits-trop-largement-à-valider) | peu fréquent |
| | [6. Services à l'accueil exclusif sans aucune restriction déclarée](#6-accueil-exclusif-sans-restriction-déclarée-à-valider) | peu fréquent |
| | [7. Publics de plusieurs dimensions réunis sans le « et »](#7-publics-de-plusieurs-dimensions-réunis-à-valider) | peu fréquent |
| | [8. Limites d'âge prises sur le lieu, même si le service a les siennes](#8-limites-dâge-prises-sur-le-lieu-à-valider) | peu fréquent |
| | [9. Restriction géographique plus fine que le département seulement en texte](#9-restriction-géographique-seulement-en-texte-à-valider) | non mesuré |
| La personne ne peut pas y accéder | [10. Rendez-vous ou inscription exigés sans mention](#10-rendez-vous-ou-inscription-exigés-sans-mention-) | systématique | ✅ |
| | [11. Service « gratuit » quand le prix est inconnu](#11-service-gratuit-par-défaut-à-valider) | fréquent |
| | [12. Accessibilité aux personnes à mobilité réduite non reprise](#12-accessibilité-pmr-non-reprise-) | systématique | ✅ |
| | [13. Saturation du service partiellement reprise](#13-saturation-du-service-partiellement-reprise-) | peu fréquent | ✅ |
| | [14. Mode de contact proposé après retrait du contact](#14-mode-de-contact-proposé-après-retrait-du-contact-à-valider) | rare |
| Le service n'est pas trouvé | [15. Publics prioritaires non repris quand `publics.accueil` vaut 1](#15-publics-prioritaires-non-repris-quand-laccueil-vaut-1-) | systématique | ✅ |
| | [16. Services écartés faute de thématique](#16-services-écartés-faute-de-thématique-à-valider) | fréquent |
| | [17. Lieux sans commune ni coordonnées](#17-lieux-sans-commune-ni-coordonnées-à-valider) | fréquent |
| | [18. Services toujours « en-presentiel », zone limitée au département du lieu](#18-présentiel-et-zone-départementale-par-défaut-à-valider) | systématique |
| | [19. Nom propre des services non repris](#19-nom-propre-des-services-non-repris-à-valider) | systématique |
| | [20. Champs propres à chaque catégorie non repris](#20-champs-propres-à-chaque-catégorie-non-repris-à-valider) | systématique |
| Autre risque | [21. SIRET non repris](#21-siret-non-repris-à-valider) | rare |
| | [22. Réseaux sociaux non repris](#22-réseaux-sociaux-non-repris-à-valider) | systématique |
| | [23. Champs en double dans `position`](#23-champs-en-double-dans-la-localisation-à-valider) | — |

## Détail

Dans chaque section, le constat est séparé en deux : ce que contiennent les données
Soliguide, et ce qu'en fait data·inclusion.

### 1. Fermeture temporaire cachant les horaires habituels ✅

| | |
|---|---|
| **Risque** | L'usager ne voit pas les horaires habituels : la structure et ses services apparaissent seulement comme fermés, sans explication ni date de réouverture. |
| **Ampleur** | 215 lieux avec `tempInfos.closure.actif` à `true` (685 services) |
| **Données Soliguide** | Chaque lieu porte un bloc `tempInfos.closure` (champs `actif`, `dateDebut`, `dateFin`, `description`). `tempInfos.closure.actif` vaut `true` pour 215 lieux : pour 27 d'entre eux `tempInfos.closure.dateDebut` est postérieure à la date observée, pour 3 `tempInfos.closure.dateFin` est antérieure, et pour 93 `tempInfos.closure.dateFin` est vide. |
| **Traitement data·inclusion** | Quand `tempInfos.closure.actif` vaut `true`, `horaires_accueil` de la structure et de tous ses services reçoit « fermeture temporaire » à la place de `newhours`. `dateDebut`, `dateFin` et `description` ne sont pas lus. |
| **Question à Soliguide** | `tempInfos.closure.actif` signifie-t-il « en cours aujourd'hui » ou « programmé » ? Les lieux où `tempInfos.closure.actif` vaut `true` avec `dateFin` vide sont-ils revus régulièrement ? |
| **Proposition** | Toujours publier `newhours` dans `horaires_accueil`, et y ajouter la fermeture comme une exception datée de `dateDebut` à `dateFin`, ce que permet le format OpenStreetMap (horaires habituels suivis de « 2026 Dec 23-2027 Jan 05 closed "fermeture temporaire" »). Cela évite de comparer `dateDebut` et `dateFin` à la date du jour. Quand `dateFin` est vide, la fermeture continue de remplacer `newhours`. À vérifier au préalable : que le contrôle des horaires accepte ces règles datées. |

### 2. Horaires temporaires cachant les horaires habituels ✅

| | |
|---|---|
| **Risque** | L'usager ne voit pas les horaires habituels : la structure et ses services apparaissent avec les seuls horaires temporaires, sans indication qu'ils sont temporaires ni date de retour aux horaires habituels. |
| **Ampleur** | 273 lieux avec `tempInfos.hours.actif` à `true` (1 162 services) |
| **Données Soliguide** | Chaque lieu porte un bloc `tempInfos.hours` (champs `actif`, `dateDebut`, `dateFin`, `description`, `hours`). `tempInfos.hours.actif` vaut `true` pour 273 lieux : pour 7 d'entre eux `tempInfos.hours.dateDebut` est postérieure à la date observée, et pour 163 `tempInfos.hours.dateFin` est vide. 12 de ces lieux ont aussi `tempInfos.closure.actif` à `true`. |
| **Traitement data·inclusion** | Quand `tempInfos.hours.actif` vaut `true`, `horaires_accueil` de la structure et de ses services reçoit `tempInfos.hours.hours` à la place de `newhours`. Exceptions : les services dont `differentHours` vaut `true` gardent leurs propres `hours` (181 des 1 284 services reçus pour ces lieux), et la fermeture du [point 1](#1-fermeture-temporaire-cachant-les-horaires-habituels-) l'emporte. `dateDebut`, `dateFin` et `description` ne sont pas lus. |
| **Question à Soliguide** | `tempInfos.hours.actif` signifie-t-il « en cours aujourd'hui » ou « programmé » ? Les lieux où `tempInfos.hours.actif` vaut `true` avec `dateFin` vide sont-ils revus régulièrement ? |
| **Proposition** | Toujours publier `newhours` dans `horaires_accueil`, et y ajouter les horaires de `tempInfos.hours.hours` comme une exception datée de `dateDebut` à `dateFin`, ce que permet le format OpenStreetMap (horaires habituels suivis de « 2026 Dec 23-2027 Jan 05 Mo-Fr 09:00-12:00 »). Cela évite de comparer `dateDebut` et `dateFin` à la date du jour. Quand `dateFin` est vide, les horaires temporaires continuent de remplacer `newhours`. À vérifier au préalable : que le contrôle des horaires accepte ces règles datées. |

### 3. Message temporaire partiellement repris ✅

| | |
|---|---|
| **Risque** | L'usager ne voit que le titre du message sur la structure, sans son contenu ni sa période, et rien sur les services. |
| **Ampleur** | 293 lieux avec `tempInfos.message.actif` à `true` (1 153 services) |
| **Données Soliguide** | Chaque lieu porte un bloc `tempInfos.message` (champs `actif`, `name`, `description`, `dateDebut`, `dateFin`). `tempInfos.message.actif` vaut `true` pour 293 lieux ; `name`, `description` et `dateDebut` sont alors toujours remplis, et toujours vides sinon. `name` est court (27 caractères en médiane, 135 au plus). `description` est en HTML (paragraphes, gras, listes, liens, images) et fait 96 caractères en médiane une fois les balises retirées, 1 142 au plus. `dateFin` est vide pour 141 lieux ; `dateDebut` est postérieure à la date observée pour 18, `dateFin` antérieure pour 4, et `dateDebut` antérieure à 2026 pour 95 (dont 44 avant 2025). Quelques dates sont inexploitables : une `dateDebut` en l'an « 0025 », 2 `dateFin` avec une année à six chiffres, 9 `dateFin` en 2028 ou après. D'après une recherche de mots-clés (fermé, suspendu, congés, horaires, ouvert…), 117 `name` et 135 `description` parlent de fermeture ou d'horaires, dont 53 dans `description` seulement ; 143 de ces lieux n'ont ni `tempInfos.closure.actif` ni `tempInfos.hours.actif` à `true`. |
| **Traitement data·inclusion** | `description` de la structure reçoit « Information temporaire : » suivi de `tempInfos.message.name`, avant la description du lieu. `tempInfos.message.actif`, `description`, `dateDebut` et `dateFin` ne sont pas lus. La `description` des services ne reçoit rien. |
| **Question à Soliguide** | `tempInfos.message.description` peut-il être republié, sachant que 32 contiennent ce qui ressemble à un numéro de téléphone et 5 à une adresse électronique ? Les messages sans `dateFin`, ou dont `dateDebut` est antérieure à 2026, sont-ils revus régulièrement ? Pourquoi une fermeture ou un changement d'horaires sont-ils saisis en message plutôt que dans `tempInfos.closure` ou `tempInfos.hours` ? Les dates peuvent-elles être contrôlées à la saisie ? |
| **Proposition** | Écrire la période à côté du message (`dateDebut`, et `dateFin` quand elle est plausible), sans la comparer à la date du jour. Reporter dans la `description` de chaque service le même texte que dans celle de la structure. Selon la réponse de Soliguide, y ajouter `tempInfos.message.description` converti en texte. |

### 4. Commentaire des horaires non repris ✅

| | |
|---|---|
| **Risque** | L'usager voit des horaires hebdomadaires alors que le lieu n'ouvre, par exemple, qu'une fois par mois ou sur rendez-vous : la précision donnée en commentaire n'apparaît pas. |
| **Ampleur** | 129 lieux (0,5 %) dont `newhours.description` est rempli, 37 services dont `differentHours` vaut `true` et `hours.description` est rempli, et 3 lieux dont `tempInfos.hours.actif` vaut `true` et `tempInfos.hours.hours.description` est rempli |
| **Données Soliguide** | Chaque grille d'horaires (`newhours`, `services_all[].hours`, `tempInfos.hours.hours`) porte un texte libre `description`, en texte brut, de 24 caractères en médiane et 261 au plus. Sur 169 commentaires remplis (74 valeurs différentes) : 89 (53 %) valent « Source : la DIHAL - SIAO », une provenance et non une précision sur les horaires. Une quarantaine restreignent la grille (« 1 fois par mois », « 3ème mercredi du mois », « semaines paires », « sur rendez-vous », « hors vacances scolaires ») : la grille hebdomadaire seule ne décrit alors pas l'ouverture réelle. Une vingtaine, de 100 à 261 caractères, décrivent d'autres horaires que ceux de la grille (secrétariat, permanence téléphonique, jours d'inscription et jours de distribution), ou précisent que la grille n'est pas celle de l'accueil du public. 7 commentaires contiennent des retours à la ligne et 3 des points-virgules. |
| **Traitement data·inclusion** | `description` n'est pas repris : `horaires_accueil` ne contient que la grille et la mention des jours fériés. Le format OpenStreetMap n'admet un texte libre qu'entre guillemets et rattaché à une plage horaire, ce qui ne convient ni à une mention de source ni aux commentaires longs. |
| **Question à Soliguide** | `description` peut-il être nettoyé pour ne contenir qu'une condition ou une fréquence courte et utile (« 1 fois par mois », « sur rendez-vous »), sans mention de source ni texte long ? |
| **Proposition** | Une fois le champ nettoyé par Soliguide, reprendre `description` dans `horaires_accueil`, comme commentaire rattaché aux plages d'ouverture. |

### 5. Publics sans équivalent ou traduits trop largement (à valider)

| | |
|---|---|
| **Risque** | La personne n'est pas éligible |
| **Ampleur** | 1,9 % des services, réservés à un public et repris « tous-publics » |
| **Données Soliguide** | Soliguide décrit les publics par 19 valeurs réparties en quatre dimensions. 1,9 % des services sont réservés aux seuls publics « men », « lgbt », « hiv », « prostitution », « mentalHealth » ou « regular ». |
| **Traitement data·inclusion** | Ces six valeurs n'ont pas d'équivalent et sont ignorées : les services concernés sont repris comme « tous-publics ». D'autres traductions sont larges : « isolated » donne à la fois « personnes en situation d'urgence » et « seniors » ; « addiction » donne « personnes en situation d'urgence ». |
| **Question** | Ces choix conviennent-ils ? |
| **Proposition** | Ne jamais publier « tous-publics » quand l'accueil est exclusif ; à défaut de traduction, écrire le public dans les précisions. |

### 6. Accueil exclusif sans restriction déclarée (à valider)

| | |
|---|---|
| **Risque** | La personne n'est pas éligible |
| **Ampleur** | 4,7 % des services |
| **Données Soliguide** | 4,7 % des services ont `publics.accueil` = 2 mais toutes les valeurs cochées dans les quatre dimensions de publics. |
| **Traitement data·inclusion** | Une dimension dont toutes les valeurs sont cochées est ignorée. Aucun public n'étant retenu, ces services sont repris comme « tous-publics ». |
| **Question à Soliguide** | Que signifie un accueil exclusif sans restriction ? La restriction porte-t-elle sur l'âge ou figure-t-elle dans la description des publics ? |
| **Proposition** | Aucune à ce stade. |

### 7. Publics de plusieurs dimensions réunis (à valider)

| | |
|---|---|
| **Risque** | La personne n'est pas éligible |
| **Ampleur** | 2,1 % des services |
| **Données Soliguide** | Les dimensions de publics se cumulent : un service peut être réservé aux femmes *et* en demande d'asile. 2,1 % des services ont un accueil exclusif qui restreint au moins deux dimensions. |
| **Traitement data·inclusion** | Les publics de toutes les dimensions sont réunis en une seule liste. Le service de l'exemple est repris avec « femmes » et « personnes exilées », ce qui se lit comme l'un *ou* l'autre. |
| **Question** | Le schéma data·inclusion permet-il d'exprimer ce « et » ? |
| **Proposition** | À défaut, l'écrire dans les précisions. |

### 8. Limites d'âge prises sur le lieu (à valider)

| | |
|---|---|
| **Risque** | La personne n'est pas éligible |
| **Ampleur** | 1,9 % des services |
| **Données Soliguide** | Le lieu et chacun de ses services portent des limites d'âge. 1,9 % des services déclarent leurs propres publics avec des limites différentes de celles de leur lieu. |
| **Traitement data·inclusion** | Les limites d'âge sont toujours prises sur le lieu ; celles du service ne sont pas lues. |
| **Question** | — |
| **Proposition** | Appliquer la même règle d'héritage que pour les autres publics. |

### 9. Restriction géographique seulement en texte (à valider)

| | |
|---|---|
| **Risque** | La personne n'est pas éligible |
| **Ampleur** | Non mesurable |
| **Données Soliguide** | Un service réservé aux habitants d'une commune ou d'un quartier ne l'indique que dans un texte libre. Ce point n'a pas été mesuré. |
| **Traitement data·inclusion** | La zone d'éligibilité est toujours le département du lieu ; les textes libres de Soliguide sont repris tels quels, dans les précisions sur les publics et les conditions d'accès. |
| **Question à Soliguide** | Un champ structuré est-il envisageable ? |
| **Proposition** | Aucune à ce stade. |

### 10. Rendez-vous ou inscription exigés sans mention ✅

| | |
|---|---|
| **Risque** | L'usager ne sait pas qu'il faut un rendez-vous ou une inscription : le service ne propose pas de se présenter, mais rien n'en donne la raison. |
| **Ampleur** | 13 807 services (13 %) avec `modalities.appointment.checked` à `true` et 6 292 (6,1 %) avec `modalities.inscription.checked` à `true`, sans texte de précision |
| **Données Soliguide** | Le lieu et chaque service portent un bloc `modalities` ; celui du service s'applique quand `differentModalities` vaut `true`, celui du lieu sinon. `modalities.appointment.checked` vaut `true` pour 34 045 services (33 %), dont 13 807 sans `modalities.appointment.precisions`. `modalities.inscription.checked` vaut `true` pour 14 832 services (14 %), dont 6 292 sans `modalities.inscription.precisions`. `modalities.inconditionnel` vaut `true` exactement quand aucune des cases `appointment.checked`, `inscription.checked` et `orientation.checked` n'est cochée (aucune exception sur les services repris). À l'inverse, 2 109 services ont un `appointment.precisions` et 872 un `inscription.precisions` alors que la case correspondante n'est pas cochée. |
| **Traitement data·inclusion** | `modalities.appointment.checked` et `modalities.inscription.checked` ne sont pas lus directement. `modes_mobilisation` reçoit « se-presenter » seulement quand `modalities.inconditionnel` vaut `true` : un service sur rendez-vous ou sur inscription ne le propose donc pas. `mobilisation_precisions` reçoit `appointment.precisions`, `inscription.precisions` et `orientation.precisions`, que la case soit cochée ou non. Quand la case est cochée sans texte de précision, rien n'indique qu'un rendez-vous ou une inscription est exigé. |
| **Question à Soliguide** | Un texte dans `modalities.appointment.precisions` ou `modalities.inscription.precisions` sans que la case soit cochée est-il un reliquat de saisie, ou une exigence réelle ? |
| **Proposition** | Quand `modalities.appointment.checked` ou `modalities.inscription.checked` vaut `true`, ajouter « Sur rendez-vous. » ou « Sur inscription. » dans `mobilisation_precisions`, avant le texte de précision éventuel. |

### 11. Service gratuit par défaut (à valider)

| | |
|---|---|
| **Risque** | La personne ne peut pas y accéder |
| **Ampleur** | 7,4 % des services |
| **Données Soliguide** | La case « payant » (`modalities.price.checked`) est absente pour 7,4 % des services. |
| **Traitement data·inclusion** | Un service est « payant » si la case est cochée, « gratuit » dans tous les autres cas, y compris quand l'information est absente. |
| **Question** | — |
| **Proposition** | Laisser `frais` vide dans ce cas. |

### 12. Accessibilité PMR non reprise ✅

| | |
|---|---|
| **Risque** | L'usager à mobilité réduite ne sait pas si le lieu lui est accessible : aucune information d'accessibilité n'est publiée. |
| **Ampleur** | 10 596 lieux (37 %) avec `modalities.pmr.checked` à `true`, non signalés comme accessibles |
| **Données Soliguide** | Le lieu porte `modalities.pmr.checked`, un booléen sans précision associée : `true` pour 10 596 lieux (37 %), `false` pour 15 215 (53 %), absent pour 2 841 (10 %). Chaque service porte le même champ, qui s'applique quand `differentModalities` vaut `true` : parmi ces services, `true` pour 5 781, `false` pour 13 440, absent pour 982. Aucun lien vers une fiche d'accessibilité n'est fourni. |
| **Traitement data·inclusion** | `modalities.pmr.checked` n'est pas repris, ni pour le lieu ni pour le service. `accessibilite_lieu` de la structure reste vide pour toutes les structures : ce champ attend un lien vers une fiche d'accessibilité, pas un oui/non. |
| **Question à Soliguide** | `modalities.pmr.checked` à `false` signifie-t-il que le lieu n'est pas accessible, ou que la case n'a pas été cochée ? |
| **Proposition** | Remplir `accessibilite_lieu` à partir d'[Acceslibre](https://acceslibre.beta.gouv.fr/) : rapprocher les lieux Soliguide des établissements d'Acceslibre et publier le lien vers leur fiche. Comparer ensuite l'accessibilité décrite par Acceslibre avec `modalities.pmr.checked` (celui du service quand `differentModalities` vaut `true`, celui du lieu sinon). Pour Soliguide : contribuer à ce commun en y versant ses données d'accessibilité, plutôt que de les maintenir séparément. |

### 13. Saturation du service partiellement reprise ✅

| | |
|---|---|
| **Risque** | L'usager est orienté vers un service saturé sans le savoir, ou sans connaître les précisions données sur cette saturation. |
| **Ampleur** | 1 518 services (1,5 %) avec `saturated.status` à « MODERATE », et 1 010 services (1,0 %) dont `saturated.precision` est rempli |
| **Données Soliguide** | Chaque service porte un bloc `saturated` (champs `status` et `precision`). `saturated.status` vaut « HIGH » pour 498 services, « MODERATE » pour 1 518 (1,5 %) et « LOW » pour 100 785. `saturated.precision`, un texte libre de 90 caractères environ, est rempli pour 1 010 services : 83 à « HIGH », 217 à « MODERATE » et 710 à « LOW ». |
| **Traitement data·inclusion** | Quand `saturated.status` vaut « HIGH », `description` du service reçoit la phrase « Attention, la structure est très sollicitée pour ce service. ». Rien n'est ajouté pour « MODERATE ». `saturated.precision` n'est pas lu, quel que soit le niveau. |
| **Question** | — |
| **Proposition** | Garder la phrase d'alerte pour « HIGH » seulement, et la faire suivre de `saturated.precision` quand il est rempli. Pour « MODERATE » et « LOW », ajouter `saturated.precision` seul à la `description` du service quand il est rempli. |

### 14. Mode de contact proposé après retrait du contact (à valider)

| | |
|---|---|
| **Risque** | L'usager voit « envoyer-un-courriel » ou « telephoner » proposé pour un service qui n'affiche plus de courriel ou de téléphone. |
| **Ampleur** | 111 services dont le `courriel` est retiré après la reprise, et 11 dont le `telephone` est retiré |
| **Données Soliguide** | `entity.mail` et `entity.phones[].phoneNumber` sont remplis pour ces services : le retrait vient des traitements data·inclusion, pas des données Soliguide. |
| **Traitement data·inclusion** | `modes_mobilisation` est calculé à partir des contacts Soliguide. Les contacts sont ensuite contrôlés : un courriel est retiré si son titulaire s'est opposé à sa diffusion (8 services) ou s'il est en erreur (103 services) ; un téléphone est retiré en cas d'opposition ou s'il est inexploitable (11 services). `modes_mobilisation` n'est pas recalculé après ce retrait. |
| **Question** | — |
| **Proposition** | Après le contrôle des contacts, retirer « envoyer-un-courriel » quand `courriel` est vide et « telephoner » quand `telephone` est vide, pour toutes les sources. |

### 15. Publics prioritaires non repris quand l'accueil vaut 1 ✅

| | |
|---|---|
| **Risque** | Une recherche par public ne fait pas ressortir les services qui s'adressent d'abord à ce public : ils sont présentés comme ouverts à tous, sans distinction. |
| **Ampleur** | 12 866 services (13 %) dont le `publics.accueil` applicable vaut 1, répartis sur 3 590 lieux à cette valeur |
| **Données Soliguide** | Le lieu et chaque service portent un bloc `publics` : `accueil` (0, 1 ou 2), quatre listes (`administrative`, `familialle`, `gender`, `other`), `age` et `description`. Le bloc du service s'applique quand `differentPublics` vaut `true`, celui du lieu sinon. D'après les données, 0 correspond à un accueil inconditionnel (toutes les valeurs cochées pour 20 868 des 20 870 lieux), 2 à un accueil exclusif et 1 à un accueil préférentiel (voir [`publics.accueil`](#publicsaccueil)). `publics.accueil` applicable vaut 1 pour 12 866 services : 9 933 d'entre eux (77 %) ont au moins une des quatre listes incomplète (`administrative` pour 4 508, `familialle` pour 4 080, `other` pour 2 995, `gender` pour 662), et 7 056 ont une `publics.description`. |
| **Traitement data·inclusion** | Les quatre listes ne sont lues que si `publics.accueil` vaut 2. Pour la valeur 1, `publics` du service reçoit « tous-publics ». `publics.description` et `publics.age` sont repris dans `publics_precisions` quelle que soit la valeur de `publics.accueil`. Pour 4 478 services à la valeur 1, une liste est incomplète et `publics.description` est vide : rien n'indique alors les publics visés. |
| **Question** | — |
| **Proposition** | Garder « tous-publics » dans `publics`, et ajouter dans `publics_precisions` une phrase nommant les publics accueillis en priorité, d'après les quatre listes. |

### 16. Services écartés faute de thématique (à valider)

| | |
|---|---|
| **Risque** | Le service n'est pas trouvé |
| **Ampleur** | 7,0 % des services |
| **Données Soliguide** | Chaque service porte une catégorie Soliguide. Certaines n'ont pas d'équivalent évident dans les thématiques data·inclusion : hygiène (douches, toilettes, laverie), spécialités médicales, services pratiques (prises, téléphone, bagagerie). |
| **Traitement data·inclusion** | Un service dont la catégorie ne correspond à aucune thématique est écarté : 7,0 % des services. « Psychiatrie » et « Coiffeur » le sont par oubli dans la liste de correspondance plutôt que par choix. 281 structures se retrouvent sans service. |
| **Question** | Ces exclusions sont-elles toujours voulues ? Les spécialités médicales ne relèvent-elles pas de « accès aux soins », la psychiatrie de « santé mentale » ? |
| **Proposition** | Revoir la liste en [§ 4.1 de mapping.md](mapping.md#41-catégories-de-services--thématiques) et y inscrire toutes les catégories. |

### 17. Lieux sans commune ni coordonnées (à valider)

| | |
|---|---|
| **Risque** | Le service n'est pas trouvé |
| **Ampleur** | 8,0 % des lieux, 4,8 % des services |
| **Données Soliguide** | Tous les lieux ont une commune, un code postal et des coordonnées. 10 % des lieux ont une voie vide dans `position.address`, alors que `position.adresse` est remplie ; 8,0 % n'ont ni voie ni complément d'adresse. |
| **Traitement data·inclusion** | Aucune adresse n'est créée pour un lieu sans voie ni complément. Ces lieux (8,0 %) et leurs services (4,8 %) sont repris sans commune, code postal ni coordonnées. `position.adresse` n'est pas lu. |
| **Question à Soliguide** | Une voie vide est-elle un masquage volontaire de l'adresse ? |
| **Proposition** | Créer l'adresse dans tous les cas, au moins avec la commune ; ne reprendre `position.adresse` que si ce n'est pas un masquage. |

### 18. Présentiel et zone départementale par défaut (à valider)

| | |
|---|---|
| **Risque** | Le service n'est pas trouvé |
| **Ampleur** | Tous les services |
| **Données Soliguide** | Soliguide ne fournit ni le mode d'accueil (sur place, à distance) ni la zone géographique desservie par un service. |
| **Traitement data·inclusion** | Par hypothèse, tous les services sont « en-presentiel » et leur zone d'éligibilité est le département du lieu. |
| **Question à Soliguide** | Ces hypothèses sont-elles raisonnables ? |
| **Proposition** | Aucune à ce stade. |

### 19. Nom propre des services non repris (à valider)

| | |
|---|---|
| **Risque** | Le service n'est pas trouvé |
| **Ampleur** | 26 % des services ont un nom |
| **Données Soliguide** | 26 % des services ont un nom propre (`name`), différent du libellé de leur catégorie dans 95 % des cas. Ces noms sont de qualité inégale (« Conseil », « petitdej », mais aussi « Ateliers sur la citoyenneté, l'accès aux droits… »). |
| **Traitement data·inclusion** | Le nom propre est ignoré : le service est toujours nommé d'après le libellé de sa catégorie. Un service mal classé par son contributeur est ainsi publié sous le nom d'une autre catégorie. |
| **Question** | Ce nom est-il fiable et destiné au public ? |
| **Proposition** | L'utiliser quand il existe et diffère du libellé de la catégorie. |

### 20. Champs propres à chaque catégorie non repris (à valider)

| | |
|---|---|
| **Risque** | Le service n'est pas trouvé |
| **Ampleur** | 16 % des services |
| **Données Soliguide** | 16 % des services reçus renseignent des champs propres à leur catégorie (`categorySpecificFields`) : type de produits alimentaires, type de cours, type de domiciliation… |
| **Traitement data·inclusion** | Aucun de ces champs n'est lu. |
| **Question** | Lesquels seraient utiles aux prescripteurs ? |
| **Proposition** | Les ajouter à la description, ou s'en servir pour affiner les thématiques. |

### 21. SIRET non repris (à valider)

| | |
|---|---|
| **Risque** | Autre risque |
| **Ampleur** | 71 lieux |
| **Données Soliguide** | `registrations.siret.value` est rempli pour 71 lieux reçus, avec une portée « organization » ou « establishment ». |
| **Traitement data·inclusion** | Le champ n'est pas lu : `siret` reste vide pour toutes les structures. |
| **Question** | Ce champ va-t-il se généraliser ? |
| **Proposition** | Le reprendre dans `siret`, au moins quand la portée est « establishment ». |

### 22. Réseaux sociaux non repris (à valider)

| | |
|---|---|
| **Risque** | Autre risque |
| **Ampleur** | Facebook : 31 % des lieux ; Instagram : 13 % |
| **Données Soliguide** | `entity.facebook` est rempli pour 31 % des lieux reçus, `entity.instagram` pour 13 %. |
| **Traitement data·inclusion** | Ces champs ne sont pas lus ; le schéma data·inclusion n'a pas de champ pour les réseaux sociaux. |
| **Question** | Sont-ils utiles ? |
| **Proposition** | Aucune à ce stade. |

### 23. Champs en double dans la localisation (à valider)

| | |
|---|---|
| **Risque** | Autre risque |
| **Ampleur** | — |
| **Données Soliguide** | `position` contient des champs en double (`adresse`/`address`, `ville`/`city`, `codePostal`/`postalCode`…), et un bloc `close` existe au niveau du lieu. |
| **Traitement data·inclusion** | Seule la série en anglais est lue (`address`, `city`, `postalCode`…). Le bloc `close` du lieu n'est pas lu. |
| **Question à Soliguide** | Lesquels sont d'anciens champs voués à disparaître ? |
| **Proposition** | Aucune à ce stade. |

## Propositions d'amélioration de l'API Soliguide

Ces propositions portent sur les données fournies par Soliguide, et non sur leur
reprise par data·inclusion.

### `publics.accueil`

- **Des valeurs qui se décrivent elles-mêmes.** `publics.accueil` vaut 0, 1 ou 2, ce
  qui ne dit rien de sa signification. D'après les données, 0 correspond à un accueil
  inconditionnel, 2 à un accueil exclusif, et 1 à un niveau intermédiaire. Des valeurs
  nommées (par exemple « inconditionnel », « préférentiel », « exclusif ») éviteraient
  de le deviner.
- **Des incohérences avec les publics déclarés.** 2 lieux à la valeur 0 restreignent
  pourtant une dimension de publics. À l'inverse, toutes les valeurs des quatre
  dimensions (`publics.administrative`, `publics.familialle`, `publics.gender`,
  `publics.other`) sont cochées pour 614 des 3 590 lieux à la valeur 1 et pour 951
  des 4 192 lieux à la valeur 2 : un accueil préférentiel ou exclusif qui ne désigne
  aucun public.
- **Une liste redondante quand l'accueil est inconditionnel.** Les 20 868 lieux à la
  valeur 0 sans restriction énumèrent les 19 valeurs des quatre dimensions. Des listes
  vides, ou absentes, diraient la même chose.

### Textes en HTML

Certains textes libres sont fournis en HTML (balises et entités comme `&nbsp;`),
d'autres en texte brut, sans que rien ne l'indique dans l'API. Parmi les valeurs
remplies :

| Champ | En HTML | En texte brut |
|---|---|---|
| `description` (lieu) | 97 % | |
| `services_all[].description` | 90 % | |
| `modalities.other` (lieu et service) | 92 % | |
| `tempInfos.message.description`, `tempInfos.closure.description`, `tempInfos.hours.description` | 100 % | |
| `publics.description` (lieu et service) | | 100 % |
| `modalities.appointment.precisions`, `modalities.inscription.precisions`, `modalities.orientation.precisions`, `modalities.price.precisions` | | 100 % |
| `newhours.description`, `services_all[].saturated.precision` | | 100 % |

Un réutilisateur doit donc découvrir champ par champ lesquels convertir.
data·inclusion convertit aujourd'hui `description` et `modalities.other`.
Proposition : fournir tous les textes en texte brut (ou en Markdown), ou à défaut
documenter le format de chaque champ.

### Dates saisies sans contrôle

Les dates produites par le système (`createdAt`, `updatedAt`,
`services_all[].createdAt`) sont toutes au même format (`2026-11-20T10:00:35.133Z`)
et plausibles. Les dates saisies par les contributeurs ne sont pas contrôlées : leur
année peut être quelconque, jusqu'à sortir du format à quatre chiffres.

| Champ | Valeurs remplies | Année à six chiffres | Année hors 2015-2030 | Valeurs extrêmes |
|---|---|---|---|---|
| `tempInfos.closure.dateDebut` | 215 | 0 | 1 | an « 0026 » |
| `tempInfos.closure.dateFin` | 122 | 3 | 1 | an 3026, « +262026 » |
| `tempInfos.hours.dateDebut` | 273 | 0 | 0 | |
| `tempInfos.hours.dateFin` | 110 | 0 | 6 | an 2099 |
| `tempInfos.message.dateDebut` | 293 | 0 | 1 | an « 0025 » |
| `tempInfos.message.dateFin` | 152 | 2 | 4 | an 2040, « +020205 » |
| `services_all[].close.dateDebut` | 351 | 0 | 0 | |
| `services_all[].close.dateFin` | 239 | 2 | 4 | an 3000, « +272026 » |

Ces valeurs ressemblent à des fautes de frappe sur l'année (« 0026 » pour 2026,
« +262026 » pour 2026). Elles rendent la période inutilisable, et une année à six
chiffres fait échouer une lecture de date ordinaire. Proposition : contrôler à la
saisie que l'année est plausible et que `dateFin` n'est pas antérieure à `dateDebut`.

### Précisions sans case cochée

`modalities.appointment.precisions` est rempli pour 2 109 services alors que
`modalities.appointment.checked` vaut `false`, et `modalities.inscription.precisions`
pour 872 services alors que `modalities.inscription.checked` vaut `false`. Un
réutilisateur ne peut pas savoir si le texte est un reliquat de saisie ou une
exigence réelle. Proposition : vider la précision quand la case est décochée, ou
cocher la case quand une précision est saisie.

### Services sans moyen de contact

Le courriel, les téléphones et le site sont portés par le lieu (`entity.mail`,
`entity.phones[]`, `entity.website`). Un service n'a aucun champ de contact, et rien
ne permet de lui en donner un différent de celui du lieu, comme `differentHours` le
permet pour les horaires.

- **Des contacts saisis dans les textes des services.** Environ 10 800 services
  (11 %) contiennent ce qui ressemble à un téléphone, un courriel ou un lien dans
  `services_all[].description` ou dans `modalities.appointment.precisions`,
  `modalities.inscription.precisions` ou `modalities.orientation.precisions` : un
  téléphone dans une de ces précisions pour environ 6 000 services, par exemple.
  Ces chiffres viennent d'une recherche de motifs dans les textes et sont
  approximatifs. Un réutilisateur ne peut pas extraire ces contacts de façon fiable.
- **Des services sans aucun moyen de contact.** 633 lieux (2,2 %) n'ont ni
  `entity.mail` ni numéro dans `entity.phones[].phoneNumber`. Pour 807 de leurs
  services (0,8 % des services), `modalities.inconditionnel` ne vaut pas `true` : ils
  demandent un rendez-vous, une inscription ou une orientation. Environ 220 d'entre
  eux donnent un contact dans un de leurs textes ; environ 590 n'en donnent nulle
  part. 244 de ces 633 lieux ont un `entity.website`, sans que rien ne dise s'il
  permet la démarche.

Proposition : permettre de saisir un courriel, un téléphone et un lien propres au
service ; demander un moyen de contact quand un rendez-vous, une inscription ou une
orientation est exigé ; distinguer le site du lieu d'un lien de prise de rendez-vous
ou d'inscription en ligne.
