# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#    https://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
"""Tuplex rewrite of nes-systests/udf/pyudfs/StreamUDFBench/scalar/filterstopwords.py (E200).

Changes against the original:
1. The try/except is removed: Tuplex 0.3.6 has no syntax tree node for try and crashes in its parser (E199: 18 of
   25 UDFBench UDFs). The except branch is the function EXCEPT below. tuplex_case.py attaches it with
   .resolve(Exception, EXCEPT), so a row that raises gets the same value as in the original.
2. The type annotations are removed. The parser refuses the return annotation "-> str" ("no support for
   error annotations", ASTBuilderVisitor.cc:790). It accepts the parameter annotations, but the query then fails
   with "not yet supported" (probe/annotations.py).
3. The stop word set _stopwords is the string _STOPWORDS: the 2932 ASCII words of the original set (of
   3881), each between spaces. "w not in _stopwords" is "' ' + w + ' ' not in _STOPWORDS". Tuplex supports
   no set, and "in" on a dict fails in its code generation (probe/: p_dict_in). The words come from split(' '), so
   they hold no space, and the string test finds exactly the words of the set. The non-ASCII words are left out:
   Tuplex fails the whole query on a non-ASCII string (E199), so this rewrite runs on ASCII rows only, and an ASCII
   word never equals a non-ASCII stop word. The string test scans the string (about 18 kB) for each
   word, the set lookup of the original does not: this rewrite is slower per word by design of the workaround.
4. The list comprehension with "if" is a loop that builds the result string: Tuplex runs a comprehension with an
   "if" clause in CPython ("multiple generators not supported", probe/: p_listcomp), and an empty list [] has no
   type (probe/: p_list_append). The result is the same as ' '.join of the original list.
5. k!='' is len(k) > 0: Tuplex has no code for != on strings ("operator != for type string not yet implemented",
   probe/strings.py: fsw_nofirst). For a str, both are true for the same values.
Everything else is the original code.
"""

_STOPWORDS = (' . INSERmi _ a aan ab abans abban abbia abbiamo abbiano abbiate aber abgerufen abgerufene abgerufener '
               'abgerufenes about above aby acaba acerca acht acute acz aczkolwiek ad adesso af after again against agl '
               'agli agora ahhoz ahogy ahol ai aie aient aies ait aj aki akik akkor al alatt ale algmas algo algun alguna '
               'algunas algunes alguno algunos alguns ali all alla alle allein allem allen aller allerdings allerlei '
               'alles allg allgemein allo allora allt allzu alors als alsbald also alt altijd altre altri altro am ama '
               'amb ambos amely amelyek amelyekben amelyeket amelyet amelynek ami amikor amit amolyan amp ampleamos an '
               'anar anche ancora and anden ander andere anderem anderen anderer andererseits anderes anderm andern andernfalls '
               'anderr anders andet andre anerkannt anerkannte anerkannter anerkanntes anfangen anfing angefangen angesetze '
               'angesetzt angesetzten angesetzter ani annak ans ansetzen anstatt ante antes any ao aos apontar aquel '
               'aquela aquelas aquele aqueles aquell aquellas aquelles aquellos aquells aqui aquilo arbeid arbeiten are '
               "aren't arra arriba as asi at atras att au auch aucuns auf aufgrund aufzusuchen aura aurai auraient aurais "
               'aurait auras aurez auriez aurions aurons auront aus ausgenommen ausser ausserdem aussi author autor autre '
               'aux av avaient avais avait avant avec avemmo avendo avere avesse avessero avessi avessimo aveste avesti '
               'avete aveva avevamo avevano avevate avevi avevo avez aviez avions avoir avons avrai avranno avrebbe avrebbero '
               'avrei avremmo avremo avreste avresti avrete avuta avute avuti avuto ayant ayante ayantes ayants ayez '
               'ayons az azok azon azonban azt azzal bajo bald bana bardziej bardzo bare bastant bastante be bearbeite '
               'bearbeiten bearbeitete bearbeiteten because bedarf bedurfte been before befragen befragte befragten befragter '
               'begann begge beginnen begonnen behalten behielt bei beide beiden beiderlei beides beim beinahe being '
               'beitragen beitrugen bekannt bekannte bekannter bekennen belki below bem ben benden beni benim benne benutzt '
               'bereits berichten berichtet berichtete berichteten besonders besser bestehen besteht between bevor bez '
               'bien bietet bij bin bir biri birkez bis bisher bislang bist biz bizden bizi bizim ble blei bleiben blev '
               'bli blieb blir blitt blive bliver blivit bloss bo bom bon bort both bowiem bra brachte brachten brauchen '
               'braucht bringen bruke bsp. bu bude budem budes buna bunda bundan bunu bunun buono but by byl byla byli '
               "bylo byt bzw c ca ca. cada cali caminho can't cannot ce cela ces ceux chaque che chi ci cierta ciertas "
               'cierto ciertos cikk cikkek cikkeket cima cinque clanek clanku clanky co coi cokolwiek col collapsed com '
               'come comme como comprare comprido con conhecido consecutivi consecutivo consegueixo conseguim conseguimos '
               'conseguir consigo consigue consigueix consigueixen consigueixes consiguen consigues contra contro corrente '
               'cosa coz csak cual cuando cui cz czasami czasem czemu czy czyli d da da? daar dabei dadurch dagegen dagl '
               'dagli daha daher dahi dahin dai dal dall dalla dalle dallo dalsi dalt damals damit dan danach daneben '
               'dank danke danken dann dannen dans daran darauf daraus darf darfst darin darum darunter das dass dasselbe '
               'dat davon davor dazu de debaixo dedans defa deg degl degli dehors dei deim dein deine deinem deinen deiner '
               'deines deira deires del dela delas dele deles dell della delle dello dem demnach demselben den denen '
               'denn denna denne dennoch denselben dentro depois depuis der derart derartig deras dere derem deren derer '
               'deres derjenige derjenigen derselbe derselben derzeit des desde deshalb desligado dess dessa desselben '
               "dessen desto deswegen det detta dette deux deve devem devo devrait deze di dich did didn't die diejenige "
               'dies diese dieselbe dieselben diesem diesen dieser dieses diesseits dig din dina dinge dins dir direita '
               'direkt direkte direkten direkter disse dit ditt diye diz dizer dla dlaczego dlatego dnes do doc doch '
               "doen does doesn't dog doing dois doit doksan dokuz don't donc donde door doppelt doppio dort dorther "
               'dorthin dos dov dove drauf drei drin dritte droite drunter du due dunklen durante durch durchaus durfte '
               'durften during dus dykk dykkar e each ebbe ebben ebbero ebbi eben ebenfalls ebenso ecco ed eddig een '
               'eens efter eg egy egyes egyetlen egyik egyre ehe eher ehhez ei eigenen eigenes eigentlich ein eine einem '
               'einen einer einerseits eines einfach eingesetzt einig einige einigem einigen einiger einiges einmal eins '
               'einseitig einseitige einseitigen einseitiger einst einstmals einzig eit eitt ej ekkor el ela elas ele '
               'eles elf ella ellas elle ellen eller elles elli ellos ells els em emilyen emme empleais emplean emplear '
               'empleas empleo en encima encore end ende ene eneste enhver enn ennek enquanto ens entonces entre entsprechend '
               'entweder er era erais eram eramos eran erano eras eravamo eravate erem eren eres erhalten erhielt erhielten '
               'eri erneut ero erre erst erste ersten erster ert es esa esas ese eso esos essa essai essas esse essendo '
               'esses est esta estaba estabais estaban estabas estad estada estadas estado estados estais estamos estan '
               'estando estar estaremos estas estat estava estavam este esteja estejam estejamos estem estemos estes '
               'esteu esteve estic estive estivemos estiver estivera estiveram estiverem estivermos estivesse estivessem '
               'esto estos estou estoy estuve estuviera estuvierais estuvieran estuvieras estuvieron estuviese estuvieseis '
               'estuviesen estuvieses estuvimos estuviste estuvisteis estuvo et etc etliche ets ett ette etter etwa etwas '
               'euch eue euer eues eure eurem euren eurent eurer eures eus eusse eussent eusses eussiez eussions eut '
               'eux ez ezek ezen ezt ezzel fa faccia facciamo facciano facciate faccio facemmo facendo facesse facessero '
               'facessi facessimo faceste facesti faceva facevamo facevano facevate facevi facevo fai faig fait faites '
               'fall falls fan fand fanno farai faranno fare farebbe farebbero farei faremmo faremo fareste faresti farete '
               'fas fast faz fazer fazia fece fecero feci fel fem fer ferner feu few fez fi fim fin finden findest findet '
               'fino fire flere fleste foi fois folgende folgenden folgender folgendes folglich folk fomos font for fora '
               'foram fordern fordert forderte forderten fordi forem formos forrige fortsetzen fortsetzt fortsetzte fortsetzten '
               'fosse fossem fossero fossi fossimo foste fosti fra fragte frau frei freie freier freies from fu fue fuer '
               'fuera fuerais fueran fueras fueron fuese fueseis fuesen fueses fui fuimos fuiste fuisteis fummo furent '
               'furono further fus fusse fussent fusses fussiez fussions fut gab ganz ganze ganzem ganzen ganzer ganzes '
               'gar gbr gdy gdzie gdziekolwiek ge geb geben geblieben gebracht gedurft geehrt geehrte geehrten geehrter '
               'geen gefallen gefiel gegeben gegen gehabt gehen geht gekommen gekonnt gemacht gemocht genommen gente '
               'genug gern gesagt gesehen gestern gestrige getan geteilt geteilte getragen geweest gewesen gewollt geworden '
               'ggf gib gibi gibt giu gjorde gleich gleichwohl gleichzeitig gli gmbh go god gratulieren gratuliert gratulierte '
               'gueno gute guten ha haar hab habe haben habida habidas habido habidos habiendo habremos hace haceis hacemos '
               "hacen hacer haces had hadde hade hadn't haette hago hai haja hajam hajamos halb hallo ham han hanem hanno "
               "har has hasn't hast hasta hat hatte hatten hattest hattet haut havde have havemos haven't haver having "
               "hay haya hayamos hayan hayas he he'd he'll he's heb hebben heeft hei heihin heille hem hemos hen hende "
               "hendes hennar henne hennes hep hepsi her heraus here here's herein hers herself het heute heutige hier "
               'hiermit hiesige hij him himself hin hinein hinten hinter hinterher his hiszen ho hoch hoe hogy hogyan '
               'hon honom horas hors hos hoss hossen houve houvemos houver houvera houveram houverei houverem houveremos '
               "houveria houveriam houvermos houvesse houvessem how how's hube hubiera hubierais hubieran hubieras hubieron "
               'hubiese hubieseis hubiesen hubieses hubimos hubiste hubisteis hubo hun hundert hur hva hvad hvem hver '
               "hvilke hvilken hvis hvor hvordan hvorfor i i'd i'll i'm i've ich ici icke ide iemand iets if igen igitt "
               'ihm ihn ihnen ihr ihre ihrem ihren ihrer ihres ik iki ikke ikkje il ile ill ill. illetve ils ilyen ilyenkor '
               'im immer immerhin important in incluso ind indem indessen indietro info infolge ingen ingi iniciar inicio '
               'inkje inn inna inne innen innerhalb inni inny innych inom ins insofern inte intenta intentais intentamos '
               'intentan intentar intentas intento intet into invece inzwischen io ir irgend irgendeine irgendwas irgendwen '
               "irgendwer irgendwie irgendwo is ise isn't ison isso ist ista iste isto it it's its itse itself itt j "
               'ja jag jak jakie jakkolwiek jako je jed jede jedem jeden jedenfalls jeder jederlei jedes jednak jedoch '
               'jeg jego jeho jej jeji jejich jemand jen jene jenem jenen jener jenes jenseits jer jeres jest jeste jeszcze '
               'jetzt ji jine jiz jo jobban johon joiden joihin joiksi joilla joille joilta joina joissa joista joita '
               'joka joksi jolla jolle jolta jona jonka jos jossa josta jota jotka jsem jses jsme jsou jste ju juste '
               'kam kan kann kannst kanssa katrilyon kaum kde kdo kdyz ke kei keiden keihin keiksi keille kein keine '
               'keinem keinen keiner keinerlei keines keineswegs kell kellett keneen keneksi kenelle kenen kenet kez '
               'ki kiedy kilka kim kimden kime kimi klar klare klaren klares klein kleinen kleiner kleines koennen koennt '
               'koennte koennten kom komme kommen kommer kommt kon konkret konkrete konkreten konkreter konkretes konnte '
               'konnten korleis korso koska ktera ktere kteri kterou ktery kto ktokolwiek kuin kuka kun kunde kunne kunnen '
               'kva kvar kvarhelst kven kvi kvifor l la lag lage lagen lang langsam largo las lassen lat laut lav lavoro '
               'le lecz lediglich leer legen legte legten legyen lehet lehetett lei leicht leider lenne lenni les lesen '
               "lesz let's lett letze letzten letztendlich letztens letztes letztlich leur lhe lhes li lichten lidt liegt "
               'liest ligado lik like lille links llarg llavors lo loro los lub lui lungo m ma maar mache machen machst '
               'macht machte machten mag maga magst maioria maiorias mais majd makt mal man manche manchem manchen mancher '
               'mancherorts manches manchmal mand mange mann mas mate me med medan meer meg meget meglio mehr mehrere '
               'meihin meille mein meine meinem meinen meiner meines meist meiste meisten mellan mellett mellom mely '
               'melyek men mens mentre mer mere mert mes mesmo mest met meu meus mezi mi mia mich mie miei mientras mig '
               'mihin mij mijn mikor miksi mille milyar milyen milyon mimo min mina minden mindenki mindent mindestens '
               'mindig mine minha minhas mint mintha minua minulla minulle minulta minun minussa minusta minut minuun '
               'mio mir mis mit mithin mitt mivel mnie mochte mod modo moet moi moim moins molt molta molti molto molts '
               'mon more morgen morgige mot mu mucho muchos muessen muesst muesste muito muitos muj mukaan musi muss '
               "musst musste mussten mustn't mutta muy muze my mycket mye mykje myself n na naar nach nachdem nacher "
               'nachhinein nad nada nagy nagyobb nagyon nahm nam napiste nas nasi naszego naszych natomiast navn nawet '
               'ncht ne neben nebenan nebo ned neden negl negli nehmen nei nein nejsou nekem neki nel nell nella nelle '
               'nello nem neni nerde nerede nereye nes neu neue neuem neuen neuer neues neun nez ni nic nich nicht nichts '
               'nie niemals niemand niet niets nigdy niiden niihin niiksi niille niin nim nimm nimmer nimmt nincs nirgends '
               'nirgendwo niye no noch noe noen nog nogen noget nogle noi noiden noihin noiksi noilla noille noilta noin '
               'noina noissa noista noita noka noko nokon nokor nokre nome non nor nos nosaltres nosotras nosotros nossa '
               'nossas nosso nossos nostra nostre nostri nostro not notre nous nouveaux nove novo novy nter nu nuestra '
               'nuestras nuestro nuestros num numa nun nuo nuovi nuovo nur nutzen nutzt nutzung ny nyt o ob oben oberhalb '
               'obgleich obok obschon obwohl och od oda oder of off oft og ohne ole olemme olen olet olette oli olimme '
               'olin olisi olisimme olisin olisit olisitte olisivat olit olitte olivat olla olleet ollut oltre olyan '
               'om omdat on ona once ondan onde onder onlar onlardan onlari only ono ons ont onu ook op opp or ora oraz '
               'os oss other otra otras otro otros ott otte otto otuz ou ought our ours ourselves out outro ovat over '
               'own padding pak pan pana pani par para parce part parte pas pedig pegar peggio pela pelas pelo pelos '
               'per pero persone personnes persze pessoas peu peut pfui piu plupart po poco pod podczas pode podeis podem '
               'podemos poden poder podeu podia podle podria podriais podriamos podrian podrias poikki pokud pomimo ponad '
               'por porque potser pour pourquoi pouze povo powinien powinna powinni powinno poza prave prawie pred pres '
               'pri primer primero primo pro proc promeiro promesso proto protoze prvni przed przede przez przy pta puc '
               'puede pueden puedo punkt qu qua qual quale qualquer quan quand quando quant quanta quante quanti quanto '
               'quarto quasi quattro que quel quella quelle quelles quelli quello quels quem questa queste questi questo '
               'qui quien quienes quieto quindi quinto re reagiere reagieren reagiert reagierte rechts reeds rett rief '
               'riktig rispetto roku rund s sa sabe sabeis sabem sabemos saben saber sabes sabeu sage sagen sagt sagte '
               'sagten sagtest same samma samme sang sangen sanki sans sant sap saps sara sarai saranno sarebbe sarebbero '
               'sarei saremmo saremo sareste saresti sarete schlechter schnell schon schreibe schreiben schreibens schwierig '
               'se sea seamos sean seas sechs secondo sect sedan seg sehe sehen sehr sehrwohl seht sei seid sein seine '
               'seinem seinen seiner seines seit seitdem seite seiten seither seja sejam sejamos sekiz seks seksen selber '
               'selbst selv sem sembra sembrava semmi sen senden seni senin senke senken senkt senkte senkten sense senza '
               'ser sera serai seraient serais serait seras serei seremos serez seria seriam seriez serions serons seront '
               "ses sette setzen setzt setzte setzten seu seulement seus shan't she she'd she'll she's should shouldn't "
               'si sia siamo siano siate sich sicher sicherlich sidan siden sido sie sieben siebte siehe sieht sien siendo '
               'siete sig siihen siksi sille sin sina sind sine singen singt sinua sinulla sinulle sinulta sinun sinussa '
               'sinusta sinut sinuun sist sit sitt sitta siz sizden sizi sizin skal skulle slik slutt so sobald sobie '
               'sobre soc soeben sofern sofort sog sogar soient sois soit sok sokat sokkal solament solamente solange '
               'solc solch solche solchem solchen solcher solches soll sollen sollst sollt sollte sollten solltest solo '
               'sols som some somente somit somme sommes somos somt son sondern sono sonst sonstwo sont sooft sopra soprattutto '
               'sota sotto sou sous soviel soweit sowie sowohl soy soyez soyons spielen sta stai stando stanno starai '
               'staranno starebbe starebbero starei staremmo staremo stareste staresti starete startet startete starteten '
               'stati stato statt stattdessen stava stavamo stavano stavate stavi stavo steht steige steigen steigt stemmo '
               'stesse stessero stessi stessimo stesso steste stesti stets stette stettero stetti stia stiamo stiano '
               'stiate stieg stiegen stille sto stor strana su sua suas subito such suchen sue sugl sugli sui suis sujet '
               'sul sull sulla sulle sullo suo suoi sur sus suya suyas suyo suyos sve svych svym svymi swoje syv szemben '
               'szerint szinte t ta tages tai tak taka take taki takie takze tal tam tandis tanto tat tato tausend te '
               'tedy tegen tego teihin teile teilen teille teilte teilten tej teljes tellement tels tem tema temos tempo '
               'ten tendremos tene tened teneis tenemos tener tenga tengamos tengan tengas tengo tenha tenham tenhamos '
               'tenho tenida tenidas tenido tenidos teniendo tenim tenir teniu tentar tentaram tente tentei tento teraz '
               "terei teremos teria teriam terzo tes teto teu teus teve than that that's the their theirs them themselves "
               "then there there's these they they'd they'll they're they've thi this those through ti tid tiempo tiene "
               'tienen tienes til tilbake till tilstand tim timto tinc tinha tinham tipo tipy titel tive tivemos tiver '
               'tivera tiveram tiverem tivermos tivesse tivessem to tobie toch todo todos toen tohle toho tohoto toi '
               'tom tomto tomuto ton too tot tous tout tra trabaja trabajais trabajamos trabajan trabajar trabajas trabajo '
               'trabalhar trabalho trage tragen tras tre trilyon triplo trop trotzdem trug trzeba tu tua tuas tue tun '
               'tuo tuohon tuoi tuoksi tuolla tuolle tuolta tuon tuona tuossa tuosta tus tust tut tuto tutti tutto tuve '
               'tuviera tuvierais tuvieran tuvieras tuvieron tuviese tuvieseis tuviesen tuvieses tuvimos tuviste tuvisteis '
               'tuvo tuya tuyas tuyo tuyos twoim twoja twoje twym txt ty tych tylko tym tyto u ud ueber ugyanis uit ultimo '
               'um uma umas umso un una unas unbedingt und under une unes uno unos uns unse unsem unsen unser unsere '
               'unserem unseren unserer unseres unserm unses unten unter unterbrach unterbrechen unterhalb until unwichtig '
               'up upp usa usais usamos usan usar usas uso usw ut utan uten uw uz va vaan vad vagy vagyis vagyok vai '
               'vaig vaikka vais valaki valami valamint valeur valor vam vamos van vannak var vara varit varje vars vart '
               'varte vas vase vaya ve ved veel veja vele vem ver verdad verdade verdadeiro verdadera verdadero verdi '
               'vere vergangen vergangene vergangener vergangenes vermag vermutlich verrate verraten verriet verrieten '
               'versorge versorgen versorgt versorgte versorgten versorgtes verte very veya vi vice vid viel viele vielen '
               'vieler vieles vielleicht vielmals vier vil vilka vilkas vilken vilket ville vissza viszont vite voi voie '
               'voient volna volt voltak voltam volte voltunk vom von vont voor vor voran vorbei vore vorgestern vorher '
               'vorne vors vort vos vosaltres vosotras vosotros vostra vostre vostri vostro votre vous voy vsak vu vuestra '
               "vuestras vuestro vuestros w wachen waere wann want waren warst warum was wasn't wat we we'd we'll we're "
               "we've weder weg wegen weil weiter weitere weiterem weiteren weiterer weiteres weiterhin wel welche welchem "
               'welchen welcher welches wem wen wenig wenige weniger wenigstens wenn wenngleich wer werd werde werdet '
               "were weren't weshalb wessen wezen what what's when when's where where's which while who who's whom why "
               "why's wichtig wie wieder wiele wielu wieso wieviel wiewohl wij wil will willst wir wird wirklich wirst "
               'with wo wodurch wogegen woher wohin wohingegen wohl wohlweislich wolle wollen wollt wollte wollten wolltest '
               "wolltet womit won't woraufhin woraus worden wordt worin would wouldn't wszyscy wszystkich wszystkie wszystkim "
               "wszystko wurde wurden y ya yani yedi yirmi yli yo you you'd you'll you're you've your yours yourself "
               'yourselves z z.B. za zahlreich zal zapewne zawsze zda zde ze zehn zei zeitweise zelf zich ziehen zieht '
               'zij zijn znowu zo zog zogen zonder zou zpet zpravy zu zudem zuerst zufolge zugleich zuletzt zum zumal '
               'zur zusammen zuviel zwanzig zwar zwei zwischen ')


def filterstopwords(self,words):
    if words:
        out = ''
        first = True
        for k in words.split(' '):
            if len(k) > 0 and (' ' + k[0].lower()+k[1:] + ' ') not in _STOPWORDS:
                if first:
                    out = k
                    first = False
                else:
                    out = out + ' ' + k
        return out
    else:
        return None


def EXCEPT(self, words):
    return ''
