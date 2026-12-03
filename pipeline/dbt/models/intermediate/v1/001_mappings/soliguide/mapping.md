# Soliguide → data·inclusion : correspondance des données

Ce document décrit, sans code, comment les données de Soliguide sont reprises dans
data·inclusion. Il est destiné à être relu par l'équipe Soliguide et par l'équipe
data·inclusion.

| | |
|---|---|
| Document généré le | 2 décembre 2026 |
| Données observées | extraction Soliguide chargée dans l'entrepôt local ; lieu le plus récemment modifié : 20 novembre 2026 |
| Version des règles décrites | commit `eefee7dc` (branche `main`) |

Les règles viennent du code ; les chiffres (taux de remplissage, volumes) sont une
photographie des données observées et sont recalculés à partir des données brutes.
Ce fichier est régénéré par un agent, voir [AGENTS.md](AGENTS.md).

Sommaire :

1. [Périmètre et exclusions](#1-périmètre-et-exclusions)
2. [Vue Soliguide](#2-vue-soliguide) : chaque champ Soliguide et ce qui en est fait
3. [Vue data·inclusion](#3-vue-datainclusion) : chaque champ data·inclusion et comment il est rempli
4. [Correspondances de valeurs](#4-correspondances-de-valeurs) : catégories, publics, réseaux
5. [Traitements en aval](#5-traitements-en-aval)

Les points d'attention et propositions d'évolution sont dans [spec.md](spec.md).

## 1. Périmètre et exclusions

Soliguide fournit des **lieux**, chacun portant une liste de **services**.
data·inclusion en tire trois objets :

- une **structure** par lieu ;
- un **service** par service Soliguide ;
- une **adresse** par lieu, partagée par la structure et ses services.

L'extraction observée contient **29 873 lieux** et **115 994 services**. Tous ne sont
pas repris :

| Règle | Écartés | Reste |
|---|---|---|
| Lieux que Soliguide tient lui-même de dora (`sources[].name` = « dora »), pour ne pas les compter deux fois | 1 221 lieux et leurs 5 464 services | 28 652 lieux, 110 530 services |
| Lieux hors de France (`position.country` différent de « fr ») | 0 | idem |
| Lieux en double : quand deux lieux portent un même service (`serviceObjectId` identique), seul le lieu modifié le plus récemment est gardé | 0 | idem |
| Services sans identifiant (`serviceObjectId` absent) | 0 | idem |
| Services dont la catégorie ne correspond à aucune thématique data·inclusion (voir [§ 4.1](#41-catégories-de-services--thématiques)) | 7 719 services | 102 811 services |

Au final : **28 652 structures** et **102 811 services**.

Deux conséquences à connaître :

- 281 structures n'ont plus aucun service, tous leurs services ayant été écartés.
- 2 302 lieux n'ont pas d'adresse data·inclusion, car ils n'ont ni voie
  (`position.address`) ni complément (`position.additionalInformation`). Leur
  structure et leurs services sont repris, mais sans commune, code postal ni
  coordonnées (voir [spec.md](spec.md#15-lieux-sans-commune-ni-coordonnées-à-valider)).

## 2. Vue Soliguide

Chaque tableau liste les champs reçus de Soliguide, y compris ceux qui ne sont pas
utilisés.

- **Taux de remplissage** : part des enregistrements où le champ est présent et non
  vide (ni absent, ni nul, ni texte vide, ni liste vide), calculée sur l'ensemble
  des données reçues, avant exclusions. Pour un champ oui/non, la part de « vrai »
  est ajoutée.
- **Limite** : seul le remplissage est mesuré, pas la pertinence des valeurs. Un
  champ rempli à 100 % mais contenant toujours la même valeur n'a pas d'utilité
  réelle (c'est le cas de `status`, toujours « ONLINE »). Il resterait à vérifier,
  champ par champ, que les valeurs sont variées et exploitables.
- **Utilisation** : champs data·inclusion alimentés, préfixés par l'objet concerné
  (`structure`, `service`, `adresse`). Le détail des règles est en [§ 3](#3-vue-datainclusion).

### 2.1 Lieu

Taux calculés sur les 29 873 lieux.

#### Identité et suivi

| Champ | Taux de remplissage | Utilisation |
|---|---|---|
| `lieu_id` | 100 % | Identifiants : `structure.id`, `adresse.id`, `service.structure_id`, `service.adresse_id` |
| `_id` | 100 % | Non utilisé |
| `name` | 100 % | `structure.nom` |
| `description` | > 99,9 % | `structure.description` ; ajouté à la fin de `service.description` |
| `seo_url` | 100 % | `structure.lien_source`, `service.lien_source` |
| `updatedAt` | 100 % | `structure.date_maj`, `service.date_maj` ; sert aussi à départager les lieux en double |
| `createdAt` | 100 % | Non utilisé |
| `status` | 100 % | Non utilisé (toujours « ONLINE ») |
| `visibility` | 100 % | Non utilisé (toujours « ALL ») |
| `country` | 100 % | Non utilisé |
| `registrations.siret.value` | 0,2 % | Non utilisé |
| `registrations.siret.scope` | 0,2 % | Non utilisé |
| `services_all` | 100 % | Liste des services, voir [§ 2.2](#22-service) |

#### Contact (`entity`)

| Champ | Taux de remplissage | Utilisation |
|---|---|---|
| `entity.mail` | 76 % | `structure.courriel`, `service.courriel` |
| `entity.website` | 78 % | `structure.site_web` |
| `entity.phones` | 95 % | Liste des téléphones, voir [§ 2.3](#23-téléphones-du-lieu-entityphones) |
| `entity.facebook` | 31 % | Non utilisé |
| `entity.instagram` | 13 % | Non utilisé |
| `entity.fax` | 3,3 % | Non utilisé |
| `entity.name` | 0 % | Non utilisé |
| `entity.phone`, `entity.phone2` | 0 % | Non utilisés |

#### Localisation (`position`)

| Champ | Taux de remplissage | Utilisation |
|---|---|---|
| `position.address` | 90 % | `adresse.adresse` ; conditionne l'existence de l'adresse |
| `position.additionalInformation` | 36 % | `adresse.complement_adresse` ; conditionne l'existence de l'adresse |
| `position.city` | 100 % | `adresse.commune` |
| `position.postalCode` | 100 % | `adresse.code_postal` |
| `position.location.coordinates` | 100 % | `adresse.longitude`, `adresse.latitude` |
| `position.departmentCode` | 100 % | `service.zone_eligibilite` |
| `position.country` | 100 % | Filtre : seuls les lieux en France sont gardés |
| `position.cityCode` | 100 % | Non utilisé |
| `position.department` | 100 % | Non utilisé |
| `position.region`, `position.regionCode` | 100 % | Non utilisés |
| `position.timeZone` | 100 % | Non utilisé |
| `position.location.type` | 100 % | Non utilisé |
| `position.adresse` | 99,9 % | Non utilisé (doublon de `position.address`) |
| `position.codePostal` | 99,9 % | Non utilisé (doublon de `position.postalCode`) |
| `position.ville` | 99,9 % | Non utilisé (doublon de `position.city`) |
| `position.departement` | 99,9 % | Non utilisé (doublon de `position.department`) |
| `position.pays` | 100 % | Non utilisé (doublon de `position.country`) |
| `position.complementAdresse` | 33 % | Non utilisé (doublon de `position.additionalInformation`) |

#### Modalités d'accès (`modalities`)

Les modalités du lieu ne s'appliquent à un service que si celui-ci ne déclare pas
ses propres modalités (`differentModalities` à « faux »).

| Champ | Taux de remplissage | Utilisation |
|---|---|---|
| `modalities.inconditionnel` | 100 % — dont 49 % vrai | `service.modes_mobilisation` |
| `modalities.orientation.checked` | 100 % — dont 10 % vrai | `service.modes_mobilisation`, `service.mobilisable_par` |
| `modalities.orientation.precisions` | 9,2 % | `service.mobilisation_precisions` |
| `modalities.appointment.checked` | 100 % — dont 31 % vrai | Non utilisé |
| `modalities.appointment.precisions` | 21 % | `service.mobilisation_precisions` |
| `modalities.inscription.checked` | 100 % — dont 14 % vrai | Non utilisé |
| `modalities.inscription.precisions` | 9,6 % | `service.mobilisation_precisions` |
| `modalities.price.checked` | 91 % — dont 13 % vrai | Non utilisé (seule la valeur portée par le service est lue) |
| `modalities.price.precisions` | 11 % | `service.frais_precisions`, à défaut de précision sur le service |
| `modalities.other` | 22 % | `service.conditions_acces`, à défaut de valeur sur le service |
| `modalities.pmr.checked` | 90 % — dont 37 % vrai | Non utilisé |
| `modalities.animal.checked` | 87 % — dont 5,6 % vrai | Non utilisé |
| `modalities.thermalComfort.airConditioned` | 18 % — dont 6,6 % vrai | Non utilisé |
| `modalities.thermalComfort.heated` | 6,2 % — dont 5,8 % vrai | Non utilisé |

#### Publics (`publics`)

Les publics du lieu ne s'appliquent à un service que si celui-ci ne déclare pas ses
propres publics (`differentPublics` à « faux »).

| Champ | Taux de remplissage | Utilisation |
|---|---|---|
| `publics.accueil` | 100 % | Condition : les publics ne sont lus que si la valeur est 2 (15 % des lieux ; 0 : 72 %, 1 : 13 %) |
| `publics.administrative` | > 99,9 % | `service.publics` |
| `publics.familialle` | > 99,9 % | `service.publics` |
| `publics.gender` | > 99,9 % | `service.publics` |
| `publics.other` | > 99,9 % | `service.publics` |
| `publics.age.min` | 100 % | `service.publics_precisions` (ignoré si 0) |
| `publics.age.max` | 100 % | `service.publics_precisions` (ignoré si 99) |
| `publics.description` | 32 % | `service.publics_precisions`, à défaut de description sur le service |

#### Horaires (`newhours`)

| Champ | Taux de remplissage | Utilisation |
|---|---|---|
| `newhours.monday` … `newhours.sunday` (`open`, `timeslot[].start`, `timeslot[].end`) | 100 % — dont 91 % avec au moins un jour ouvert | `structure.horaires_accueil`, `service.horaires_accueil` |
| `newhours.closedHolidays` | 100 % | `structure.horaires_accueil`, `service.horaires_accueil` (mention jours fériés) |
| `newhours.description` | 0,5 % | `structure.horaires_accueil`, `service.horaires_accueil` (texte ajouté à la suite) |
| `newhours.<jour>.day` | 0 % | Non utilisé (présent sur 2 % des lieux, toujours vide) |
| `newhours.isTemp` | 1,1 % — dont 0 % vrai | Non utilisé |

#### Informations temporaires (`tempInfos`) et fermeture (`close`)

| Champ | Taux de remplissage | Utilisation |
|---|---|---|
| `tempInfos.closure.actif` | 100 % — dont 0,7 % vrai | `structure.horaires_accueil`, `service.horaires_accueil` : remplacés par « fermeture temporaire » |
| `tempInfos.closure.dateDebut` | 0,7 % | Non utilisé |
| `tempInfos.closure.dateFin` | 0,4 % | Non utilisé |
| `tempInfos.closure.description` | 0,5 % | Non utilisé |
| `tempInfos.hours.actif` | 100 % — dont 1,0 % vrai | Condition : les horaires temporaires remplacent les horaires habituels |
| `tempInfos.hours.hours` (même forme que `newhours`) | 1,0 % — dont 0,9 % avec au moins un jour ouvert | `structure.horaires_accueil`, `service.horaires_accueil` |
| `tempInfos.hours.dateDebut` | 1,0 % | Non utilisé |
| `tempInfos.hours.dateFin` | 0,4 % | Non utilisé |
| `tempInfos.hours.description` | 0,2 % | Non utilisé |
| `tempInfos.message.name` | 1,0 % | `structure.description` (en tête, précédé de « Information temporaire : ») |
| `tempInfos.message.description` | 1,0 % | Non utilisé |
| `tempInfos.message.actif` | 100 % — dont 1,0 % vrai | Non utilisé |
| `tempInfos.message.dateDebut` | 1,0 % | Non utilisé |
| `tempInfos.message.dateFin` | 0,5 % | Non utilisé |
| `close.closeType` | 28 % | Non utilisé |
| `close.precision` | 3,8 % | Non utilisé |
| `close.dateDebut` | 0,5 % | Non utilisé |
| `close.dateFin` | 0,3 % | Non utilisé |

#### Origine des données

| Champ | Taux de remplissage | Utilisation |
|---|---|---|
| `sources` | 14 % | Liste des sources du lieu, voir [§ 2.4](#24-sources-du-lieu-sources) |

### 2.2 Service

Éléments de `services_all`. Taux calculés sur les 115 994 services.

#### Identité et description

| Champ | Taux de remplissage | Utilisation |
|---|---|---|
| `serviceObjectId` | 100 % | `service.id` ; sert aussi à repérer les lieux en double |
| `category` | 100 % | `service.nom`, `service.type`, `service.thematiques` ; filtre : un service sans thématique est écarté |
| `description` | 75 % | `service.description` |
| `name` | 26 % | Non utilisé |
| `categorie` | 95 % | Non utilisé (ancien code numérique de catégorie) |
| `categorySpecificFields.*` | 16 % (au moins un sous-champ) | Non utilisé. Sous-champs : `activityName`, `availableEquipmentPrecisions`, `availableEquipmentType`, `babyParcelAgeType`, `canteensMealType`, `courseType`, `degreeOfChoiceType`, `dietaryAdaptationsType`, `dietaryRegimesType`, `domiciliationType`, `foodProductType`, `hygieneProductType`, `jobsList`, `mobilityAssistanceName`, `otherProductTypePrecisions`, `serviceStyleType`, `usageModality`, `voucherType`, `voucherTypePrecisions`, `wellnessActivityName` |
| `jobsList` | 0,6 % | Non utilisé |
| `createdAt` | 100 % | Non utilisé |
| `updatedAt` | < 0,1 % | Non utilisé |
| `isOpenToday` | 100 % — dont 67 % vrai | Non utilisé |
| `__v` | < 0,1 % | Non utilisé |

#### Fermeture et saturation

| Champ | Taux de remplissage | Utilisation |
|---|---|---|
| `close.actif` | > 99,9 % — dont 0,3 % vrai | `service.description` (phrase de fermeture temporaire) |
| `close.dateDebut` | 0,3 % | `service.description` (phrase de fermeture temporaire) |
| `close.dateFin` | 0,2 % | `service.description` (phrase de fermeture temporaire) |
| `saturated.status` | 100 % | `service.description` (phrase d'alerte si la valeur est « high » : 0,5 % des services) |
| `saturated.precision` | 1,0 % | Non utilisé |
| `saturated.precisionTranslation` | 0 % | Non utilisé |

#### Modalités d'accès (`modalities`)

| Champ | Taux de remplissage | Utilisation |
|---|---|---|
| `differentModalities` | 100 % — dont 18 % vrai | Condition : choisit entre les modalités du service et celles du lieu |
| `modalities.inconditionnel` | 100 % — dont 49 % vrai | `service.modes_mobilisation` |
| `modalities.orientation.checked` | 100 % — dont 8,0 % vrai | `service.modes_mobilisation`, `service.mobilisable_par` |
| `modalities.orientation.precisions` | 1,5 % | `service.mobilisation_precisions` |
| `modalities.appointment.checked` | 100 % — dont 33 % vrai | Non utilisé |
| `modalities.appointment.precisions` | 3,7 % | `service.mobilisation_precisions` |
| `modalities.inscription.checked` | 100 % — dont 14 % vrai | Non utilisé |
| `modalities.inscription.precisions` | 2,6 % | `service.mobilisation_precisions` |
| `modalities.price.checked` | 93 % — dont 11 % vrai | `service.frais` |
| `modalities.price.precisions` | 2,6 % | `service.frais_precisions` |
| `modalities.other` | 2,1 % | `service.conditions_acces` |
| `modalities.pmr.checked` | 93 % — dont 41 % vrai | Non utilisé |
| `modalities.animal.checked` | 89 % — dont 6,7 % vrai | Non utilisé |
| `modalities.thermalComfort.airConditioned` | 18 % — dont 7,3 % vrai | Non utilisé |
| `modalities.thermalComfort.heated` | 5,8 % — dont 5,6 % vrai | Non utilisé |

#### Publics (`publics`)

| Champ | Taux de remplissage | Utilisation |
|---|---|---|
| `differentPublics` | 100 % — dont 6,3 % vrai | Condition : choisit entre les publics du service et ceux du lieu |
| `publics.accueil` | 100 % | Condition : les publics du service ne sont lus que si la valeur est 2 |
| `publics.administrative` | > 99,9 % | `service.publics` |
| `publics.familialle` | > 99,9 % | `service.publics` |
| `publics.gender` | > 99,9 % | `service.publics` |
| `publics.other` | > 99,9 % | `service.publics` |
| `publics.description` | 4,6 % | `service.publics_precisions` |
| `publics.age.min`, `publics.age.max` | 100 % | Non utilisés (seules les limites d'âge du lieu sont lues) |
| `publics.showAge` | 0 % | Non utilisé |
| `accueil` | < 0,1 % | Non utilisé |

#### Horaires (`hours`)

| Champ | Taux de remplissage | Utilisation |
|---|---|---|
| `differentHours` | 100 % — dont 12 % vrai | Condition : les horaires du service remplacent ceux du lieu |
| `hours.monday` … `hours.sunday` (`open`, `timeslot[].start`, `timeslot[].end`) | 100 % — dont 93 % avec au moins un jour ouvert | `service.horaires_accueil` |
| `hours.closedHolidays` | 99,9 % | `service.horaires_accueil` (mention jours fériés) |
| `hours.description` | < 0,1 % | `service.horaires_accueil` (texte ajouté à la suite) |
| `hours.<jour>.day` | 0 % | Non utilisé |
| `hours.isTemp` | < 0,1 % — dont 0 % vrai | Non utilisé |

### 2.3 Téléphones du lieu (`entity.phones[]`)

Taux calculés sur les 32 516 téléphones. 5 % des lieux n'en ont aucun, 11 % en ont
plusieurs.

| Champ | Taux de remplissage | Utilisation |
|---|---|---|
| `phoneNumber` | 100 % | `structure.telephone`, `service.telephone` (un seul numéro retenu par lieu) |
| `label` | 48 % | Sert à choisir le numéro retenu |
| `countryCode` | 100 % | Non utilisé |
| `isSpecialPhoneNumber` | 100 % — dont 4,2 % vrai | Non utilisé |

### 2.4 Sources du lieu (`sources[]`)

Taux calculés sur les 4 170 sources déclarées (14 % des lieux en déclarent au moins une).

| Champ | Taux de remplissage | Utilisation |
|---|---|---|
| `name` | 100 % | `structure.reseaux_porteurs` ; filtre : les lieux dont une source est « dora » sont écartés |
| `ids` (`id`, `url`) | 100 % | Non utilisé |
| `isOrigin` | 100 % — dont 42 % vrai | Non utilisé |
| `license` | 29 % | Non utilisé |

## 3. Vue data·inclusion

Chaque tableau liste tous les champs du schéma data·inclusion, dans l'ordre du
schéma, y compris ceux que Soliguide ne permet pas de remplir. Ces règles décrivent
la donnée telle qu'elle sort de l'étape Soliguide ; les traitements appliqués
ensuite à toutes les sources sont décrits en [§ 5](#5-traitements-en-aval).

### 3.1 Structure

Une structure par lieu.

| Champ | Champs Soliguide | Règle |
|---|---|---|
| `source` | — | Valeur fixe : « soliguide » |
| `id` | `lieu_id` | « soliguide-- » suivi de l'identifiant du lieu |
| `nom` | `name` | Repris tel quel, après nettoyage de la ponctuation finale : des points de suspension tapés avec plusieurs points deviennent « … », un point final isolé est retiré (sauf après « etc ») |
| `date_maj` | `updatedAt` | Date de dernière modification du lieu (sans l'heure) |
| `description` | `tempInfos.message.name`, `description` | Deux paragraphes : « Information temporaire : » suivi du titre du message temporaire s'il y en a un, puis la description du lieu, convertie du HTML vers du texte mis en forme |
| `lien_source` | `seo_url` | Adresse de la fiche sur soliguide.fr : « https://soliguide.fr/fr/fiche/ » suivi de `seo_url` |
| `siret` | — | Non renseigné |
| `commune`, `code_postal`, `code_insee`, `adresse`, `complement_adresse`, `longitude`, `latitude` | voir [§ 3.3](#33-adresse) | Repris de l'adresse du lieu, quand elle existe |
| `telephone` | `entity.phones[].phoneNumber`, `entity.phones[].label` | Un seul numéro par lieu. S'il y en a plusieurs : priorité à celui dont le libellé ressemble à « Accueil », puis au numéro le plus long, puis au premier dans l'ordre alphabétique |
| `courriel` | `entity.mail` | Repris tel quel |
| `site_web` | `entity.website` | Repris tel quel |
| `horaires_accueil` | `tempInfos.closure.actif`, `tempInfos.hours`, `newhours` | Premier cas applicable : (1) fermeture temporaire active → « fermeture temporaire » ; (2) horaires temporaires actifs et renseignés → horaires temporaires ; (3) sinon horaires habituels. Conversion décrite en [§ 3.4](#34-conversion-des-horaires) |
| `accessibilite_lieu` | — | Non renseigné |
| `reseaux_porteurs` | `sources[].name` | Réseaux correspondant aux sources déclarées du lieu, sans doublon. Vide si aucune source ne correspond à un réseau. Voir [§ 4.4](#44-sources--réseaux-porteurs) |

### 3.2 Service

Un service par service Soliguide. Plusieurs champs dépendent de l'**héritage** entre
le lieu et le service :

- **modalités** : si `differentModalities` est vrai, les modalités du service
  s'appliquent ; sinon celles du lieu ;
- **publics** : si `differentPublics` est vrai, les publics du service s'appliquent ;
  sinon ceux du lieu ;
- **horaires** : si `differentHours` est vrai, les horaires du service s'appliquent ;
  sinon ceux du lieu.

| Champ | Champs Soliguide | Règle |
|---|---|---|
| `source` | — | Valeur fixe : « soliguide » |
| `structure_id` | `lieu_id` | Identifiant de la structure du lieu |
| `id` | `serviceObjectId` | « soliguide-- » suivi de l'identifiant du service |
| `nom` | `category` | Libellé français de la catégorie Soliguide (par exemple « Distribution alimentaire »). Le nom propre du service n'est pas repris |
| `description` | `description`, `close`, `saturated.status`, description du lieu | Jusqu'à quatre paragraphes : (1) description du service, convertie du HTML ; (2) si le service est fermé temporairement : « Ce service est fermé temporairement depuis le … » ou « … du … au … » selon qu'une date de fin est connue ; (3) si la saturation est « high » : « Attention, la structure est très sollicitée pour ce service. » ; (4) description du lieu |
| `lien_source` | `seo_url` du lieu | Adresse de la fiche du lieu sur soliguide.fr (identique pour tous les services du lieu) |
| `date_maj` | `updatedAt` du lieu | Date de dernière modification du lieu |
| `type` | `category` | Type de service correspondant à la catégorie. Voir [§ 4.2](#42-catégories-de-services--types-de-service) |
| `thematiques` | `category` | Thématiques correspondant à la catégorie (une ou plusieurs). Un service dont la catégorie n'a aucune thématique est écarté. Voir [§ 4.1](#41-catégories-de-services--thématiques) |
| `frais` | `modalities.price.checked` du service | « payant » si la case est cochée, « gratuit » dans tous les autres cas, y compris quand l'information est absente |
| `frais_precisions` | `modalities.price.precisions` | Précision du service, à défaut celle du lieu |
| `publics` | `publics.accueil`, `publics.administrative`, `publics.familialle`, `publics.gender`, `publics.other`, `differentPublics` | Voir la note ci-dessous |
| `publics_precisions` | `publics.age.min`, `publics.age.max` du lieu ; `publics.description` | Jusqu'à trois phrases : « L'âge minimum est de N ans. » (si l'âge minimum du lieu n'est pas 0), « L'âge maximum est de N ans. » (si l'âge maximum du lieu n'est pas 99), puis la description des publics du service, à défaut celle du lieu |
| `conditions_acces` | `modalities.other` | Texte du service, à défaut celui du lieu, converti du HTML |
| `commune`, `code_postal`, `code_insee`, `adresse`, `complement_adresse`, `longitude`, `latitude` | voir [§ 3.3](#33-adresse) | Adresse du lieu : un service a toujours l'adresse de sa structure |
| `telephone` | `entity.phones[]` du lieu | Même numéro que la structure |
| `courriel` | `entity.mail` du lieu | Même courriel que la structure |
| `modes_accueil` | — | Valeur fixe : « en-presentiel » |
| `zone_eligibilite` | `position.departmentCode` du lieu | Le département du lieu |
| `contact_nom_prenom` | — | Non renseigné |
| `lien_mobilisation` | — | Non renseigné |
| `modes_mobilisation` | `modalities.inconditionnel`, `modalities.orientation.checked` | Toujours « envoyer-un-courriel » et « telephoner ». « se-presenter » est ajouté si l'accueil est inconditionnel et qu'aucune orientation n'est demandée (modalités du service ou du lieu selon l'héritage) |
| `mobilisable_par` | `modalities.orientation.checked` | « professionnels » seulement si une orientation est demandée ; sinon « professionnels » et « usagers » (modalités du service ou du lieu selon l'héritage) |
| `mobilisation_precisions` | `modalities.appointment.precisions`, `modalities.inscription.precisions`, `modalities.orientation.precisions` | Les trois précisions (rendez-vous, inscription, orientation) mises bout à bout, un paragraphe chacune (modalités du service ou du lieu selon l'héritage) |
| `volume_horaire_hebdomadaire` | — | Non renseigné |
| `nombre_semaines` | — | Non renseigné |
| `horaires_accueil` | `tempInfos.closure.actif`, `differentHours`, `hours`, `tempInfos.hours`, `newhours` | Premier cas applicable : (1) fermeture temporaire du lieu → « fermeture temporaire » ; (2) le service a ses propres horaires → horaires du service ; (3) horaires temporaires du lieu actifs → horaires temporaires ; (4) sinon horaires habituels du lieu. Conversion décrite en [§ 3.4](#34-conversion-des-horaires) |

**Note — `publics`.** Soliguide décrit les publics selon quatre dimensions :
situation administrative, situation familiale, genre, autres. Pour chaque service :

1. On prend les publics du service s'il déclare ses propres publics
   (`differentPublics`), sinon ceux du lieu.
2. Ces publics ne sont lus que si `publics.accueil` vaut 2. Pour les valeurs 0 et 1,
   aucun public n'est retenu.
3. Une dimension où toutes les valeurs possibles sont cochées est ignorée : elle ne
   restreint rien.
4. Chaque valeur restante est traduite en public data·inclusion
   (voir [§ 4.3](#43-publics)). Certaines valeurs n'ont pas d'équivalent.
5. Si rien n'est retenu au terme de ces étapes, le service est « tous-publics ».

### 3.3 Adresse

Une adresse par lieu, à condition que le lieu ait une voie ou un complément
d'adresse. Sans cela, aucune adresse n'est créée.

| Champ | Champs Soliguide | Règle |
|---|---|---|
| `commune` | `position.city` | Repris tel quel |
| `code_postal` | `position.postalCode` | Repris tel quel |
| `code_insee` | — | Non renseigné à cette étape, calculé en aval par géocodage |
| `adresse` | `position.address` | Seule la voie est gardée : la fin « , code postal commune » est retirée. Si ce qui reste n'est guère plus que le nom de la commune ou le code postal, le champ est laissé vide (667 lieux) |
| `complement_adresse` | `position.additionalInformation` | Repris tel quel |
| `longitude` | `position.location.coordinates` | Première coordonnée |
| `latitude` | `position.location.coordinates` | Seconde coordonnée |

### 3.4 Conversion des horaires

Les horaires Soliguide (un bloc par jour de la semaine) sont convertis au format
texte d'OpenStreetMap (`opening_hours`) :

- chaque jour est écrit avec son abréviation anglaise (`Mo`, `Tu`, `We`, `Th`, `Fr`,
  `Sa`, `Su`), du lundi au dimanche ;
- un jour fermé donne « `Mo closed` » ;
- un jour ouvert donne ses créneaux, séparés par des virgules, suivis de « open » :
  « `Mo 08:30-12:00,14:00-17:00 open` ». Les heures Soliguide sont des nombres
  (830 pour 8 h 30) remis au format heures:minutes ;
- les jours sont séparés par des virgules ;
- si un commentaire accompagne les horaires (`description`), il est ajouté à la
  suite, après un point-virgule ;
- jours fériés (`closedHolidays`) : « CLOSED » ajoute « `; PH closed` », « OPEN »
  ajoute « `; PH open` », « UNKNOWN » n'ajoute rien ;
- une fermeture temporaire du lieu donne le texte « `closed "fermeture temporaire"` ».

Exemple : « `Mo 08:30-17:00 open, Tu 08:30-17:00 open, We closed, Th 08:30-17:00 open,
Fr 08:30-15:45 open, Sa closed, Su closed; PH closed` ».

Conversion : [`opening_hours.py`](../../../../../macros/udfs/soliguide/opening_hours.py).

## 4. Correspondances de valeurs

Les listes complètes sont dans les fichiers indiqués. Seuls les **écarts** sont
détaillés ici : valeurs Soliguide sans équivalent, et valeurs présentes dans les
données mais inconnues des listes.

### 4.1 Catégories de services → thématiques

Liste : [`_map_soliguide__thematiques_v1.sql`](_map_soliguide__thematiques_v1.sql).
Une catégorie peut donner plusieurs thématiques. Libellés français des catégories :
[`stg_soliguide__categories.sql`](../../../../staging/sources/soliguide/stg_soliguide__categories.sql).

**Catégories sans thématique : leurs services sont écartés** (7 719 services).

| Catégorie Soliguide | Code | Services écartés |
|---|---|---|
| Prise | `electrical_outlets_available` | 751 |
| Produits d'hygiène | `hygiene_products` | 736 |
| Gynécologie | `gynecology` | 581 |
| Toilettes | `toilets` | 563 |
| Douche | `shower` | 531 |
| Psychiatrie | `psychiatry` | 500 |
| Laverie | `laundry` | 476 |
| Trouver des soins de santé | `find_healthcare` | 379 |
| Orthophonie | `speech_therapy` | 333 |
| Couverture santé | `health_coverage` | 303 |
| Téléphone | `telephone_at_your_disposal` | 289 |
| Oto-rhino-laryngologie | `otorhinolaryngology` | 265 |
| Santé auditive | `hearing_care` | 235 |
| Coffre-fort numérique | `digital_safe` | 187 |
| Bagagerie | `luggage_storage` | 172 |
| Fontaine à eau | `fountain` | 160 |
| Activités thérapeutiques | `therapeutic_activities` | 144 |
| Bilan de santé | `health_assessment` | 135 |
| Nutrition | `nutrition` | 124 |
| Coiffeur | `hairdresser` | 97 |
| Soins optiques | `optical_care` | 70 |
| Prévention du VIH | `hiv_prevention` | 62 |
| Cardiologie | `cardiology` | 60 |
| Kinésithérapie | `kinesitherapy` | 60 |
| Animaux | `animal_assitance` | 55 |
| Dermatologie | `dermatology` | 52 |
| Pédicure | `pedicure` | 52 |
| Rhumatologie | `rheumatology` | 46 |
| Radiologie | `radiology` | 45 |
| Hébergement médical | `medical_accommodation` | 44 |
| Gastro-entérologie | `gastroenterology` | 39 |
| Endocrinologie | `endocrinology` | 30 |
| Ostéopathe | `osteopathy` | 26 |
| Pneumologie | `pneumology` | 25 |
| Vétérinaire | `vet_care` | 19 |
| Allergologie | `allergology` | 17 |
| Phlébologie | `phlebology` | 13 |
| Urologie | `urology` | 13 |
| Maladies chroniques | `chronic_diseases` | 12 |
| Masques | `face_masks` | 10 |
| Stomatologie | `stomatology` | 8 |
| Acupuncture | `acupuncture` | 0 |
| Échographie | `echography` | 0 |
| Mammographie | `mammography` | 0 |

**Catégories oubliées par la liste.** « Psychiatrie » (500 services) et « Coiffeur »
(97 services) ne figurent pas du tout dans la liste, alors que les autres catégories
du tableau y sont inscrites explicitement comme « sans thématique ». L'effet est le
même (services écartés), mais rien n'indique que ce soit voulu.

Dix catégories « parentes » connues de Soliguide ne figurent pas non plus dans la
liste, sans effet car aucun service ne les porte : Accueil, Activités, Alimentation,
Conseil, Formation et emploi, Hébergement et logement, Hygiène et bien-être,
Matériel, Santé, Technologie.

**Données.** Aucune catégorie présente dans les données n'est inconnue de la liste
des libellés.

### 4.2 Catégories de services → types de service

Liste : [`_map_soliguide__types_v1.sql`](_map_soliguide__types_v1.sql). Une catégorie
donne un seul type.

Aucun écart utile : toutes les catégories qui ont une thématique ont un type. Les
catégories sans type sont exactement celles dont les services sont déjà écartés
faute de thématique. « Coiffeur » est absent de cette liste aussi.

### 4.3 Publics

Liste : [`_map_soliguide__publics_v1.sql`](_map_soliguide__publics_v1.sql). Une valeur
Soliguide peut donner plusieurs publics data·inclusion (par exemple « isolated »
donne « personnes en situation d'urgence » et « seniors »).

**Valeurs Soliguide sans équivalent**, donc ignorées :

| Dimension | Valeur Soliguide |
|---|---|
| Situation administrative | `regular` |
| Genre | `men` |
| Autres | `hiv` |
| Autres | `lgbt` |
| Autres | `mentalHealth` |
| Autres | `prostitution` |

Conséquence : un service réservé à l'un de ces seuls publics est repris comme
« tous-publics ».

La liste contient aussi une ligne « tous-publics » qui ne correspond à aucune valeur
Soliguide et ne sert jamais.

**Données.** Toutes les valeurs de publics présentes dans les données sont connues.

### 4.4 Sources → réseaux porteurs

Liste : [`_map_soliguide__reseaux_porteurs_v1.sql`](_map_soliguide__reseaux_porteurs_v1.sql).

**Sources sans réseau porteur** :

| Source Soliguide | Lieux repris |
|---|---|
| Alisol (AD2S) | 228 |
| Société Saint Vincent de Paul | 92 |
| Crous - Pays de la Loire | 45 |

Sources avec réseau : « restos » (1 449 lieux), « Croix-Rouge française » (714),
« Conseil Départemental du 59 » (413).

**Données.** Aucune source inconnue de la liste. La source « dora » n'y figure pas
car ses lieux sont écartés en amont.

## 5. Traitements en aval

Après l'étape Soliguide, les données passent par des traitements communs à toutes
les sources. Ils peuvent modifier les valeurs décrites en § 3.

Les effets sont mesurés sur le dernier traitement complet disponible dans l'entrepôt
local : 28 650 structures, 102 802 services et 26 349 adresses Soliguide. Ces totaux
diffèrent légèrement de ceux du § 1, calculés sur une extraction plus récente.

| Étape | Ce qui est fait | Effet mesuré sur les données Soliguide |
|---|---|---|
| Géocodage des adresses | Chaque adresse est soumise à la Base Adresse Nationale. Si le résultat est jugé fiable, il remplace la commune, le code postal et les coordonnées, et fournit le code INSEE. La voie est aussi remplacée, sauf si seule la commune a été reconnue | 24 288 adresses géocodées de façon fiable (92 %) : elles seules reçoivent un `code_insee`. Voie réécrite pour 7 549 adresses (29 %), code postal modifié pour 146, commune pour 95. Coordonnées Soliguide remplacées pour 15 861 adresses (60 %), dont 1 210 déplacées de plus de 200 m environ. Les 2 061 autres adresses gardent les valeurs Soliguide, sans code INSEE |
| Contacts | Les personnes dont le courriel figure dans les données reçoivent une notification RGPD. Si elles s'opposent à la diffusion, leur courriel, leur téléphone et leur nom sont retirés ; si le courriel est en erreur, il est retiré | Les courriels Soliguide ne reçoivent pas cette notification. Un courriel Soliguide également présent dans une autre source en subit toutefois les effets : 111 services ont perdu leur courriel (8 par opposition, 103 pour courriel en erreur) |
| Contacts | Les téléphones sont mis au format standard ; un numéro inexploitable est retiré | 97 428 téléphones de services reformatés ; 11 retirés (opposition ou numéro inexploitable) |
| SIRET | Les SIRET sont confrontés à la base Sirene (établissement fermé, successeur) | Aucun : aucun SIRET n'est repris de Soliguide |
| Liens | Les adresses web sont testées et les redirections suivies. Un site qui ne répond pas est retiré | Sur 22 333 `site_web` : 832 retirés (4 %), 6 438 remplacés par l'adresse de redirection (29 %). 3 109 sites répondent par une erreur et sont gardés |
| Finalisation | Les noms de plus de 150 caractères sont tronqués | 5 structures, aucun service |
| Finalisation | Les descriptions de plus de 10 000 caractères sont tronquées | 1 structure, 5 services |
| Finalisation | Les téléphones des structures sont mis au format standard ; un numéro inexploitable est retiré | 26 588 reformatés, 2 retirés |
| Finalisation | Si un service n'a pas de zone d'éligibilité, le département de son adresse est utilisé | Aucun : la zone est toujours renseignée à partir du lieu |
| Finalisation | Les services dont le nom est de mauvaise qualité (trop vague, peu parlant) sont renommés automatiquement | 3 services |
| Finalisation | L'adresse géocodée est rattachée à la structure et au service | 4 980 services (5 %) n'ont pas d'adresse, leur lieu n'en ayant pas |
| Validation | Chaque structure et service est contrôlé par rapport au schéma data·inclusion et signalé s'il est invalide | 1 structure et 1 service invalides (description trop courte) |
| Qualité | Un score de qualité est calculé pour chaque service | Score moyen de 0,96, contre 0,89 pour les autres sources. Critère le plus faible : courriel renseigné (0,76) |
| Déduplication | Les structures qui semblent identiques, dans une même source ou entre sources, sont regroupées. Au sein d'un groupe, des structures peuvent être masquées au profit de celle dont les services ont les meilleurs scores de qualité | 1 230 structures Soliguide (4 %) sont dans un groupe de doublons : 1 042 avec une structure d'une autre source, 254 avec une autre structure Soliguide. Sources les plus rapprochées : médiation numérique (443), Ma Boussole Aidants (242), les emplois de l'inclusion (180), dora (133) |
| Publication | Les contacts pouvant relever d'une personne (courriel nominatif, téléphone mobile) sont signalés | 5 358 structures (19 %) et 14 816 services (14 %) signalés |
| Publication | Les données sont marquées comme diffusables ou non dans le jeu de données ouvert | Toutes les structures et tous les services Soliguide sont **exclus du jeu de données ouvert** |
