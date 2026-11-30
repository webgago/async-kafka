# frozen_string_literal: true

# Character tables of RFC 3454 (stringprep) as regular-expression character classes, generated from the Python
# `stringprep` module. D.1 and D.2 follow the current Unicode Bidi_Class (R/AL and L) instead of the Unicode 3.2
# lists of the RFC, because Onigmo has no Bidi_Class property. Do not edit by hand.
module Async
  module Kafka
    class Security
      module Sasl
        module Saslprep
          module Tables
            # B.1 commonly mapped to nothing (8 ranges)
            B1 = Regexp.new("[" \
              "\u{AD}\u{34F}\u{1806}\u{180B}-\u{180D}\u{200B}-\u{200D}\u{2060}\u{FE00}-\u{FE0F}\u{FEFF}" \
              "]").freeze

            # C.1.2 non-ASCII space characters (6 ranges)
            C12 = Regexp.new("[" \
              "\u{A0}\u{1680}\u{2000}-\u{200B}\u{202F}\u{205F}\u{3000}" \
              "]").freeze

            # C.2.1 ASCII control characters (2 ranges)
            C21 = Regexp.new("[" \
              "\u{0}-\u{1F}\u{7F}" \
              "]").freeze

            # C.2.2 non-ASCII control characters (11 ranges)
            C22 = Regexp.new("[" \
              "\u{80}-\u{9F}\u{6DD}\u{70F}\u{180E}\u{200C}-\u{200D}\u{2028}-\u{2029}\u{2060}-\u{2063}" \
              "\u{206A}-\u{206F}\u{FEFF}\u{FFF9}-\u{FFFC}\u{1D173}-\u{1D17A}" \
              "]").freeze

            # C.3 private use (3 ranges)
            C3 = Regexp.new("[" \
              "\u{E000}-\u{F8FF}\u{F0000}-\u{FFFFD}\u{100000}-\u{10FFFD}" \
              "]").freeze

            # C.4 non-character code points (18 ranges)
            C4 = Regexp.new("[" \
              "\u{FDD0}-\u{FDEF}\u{FFFE}-\u{FFFF}\u{1FFFE}-\u{1FFFF}\u{2FFFE}-\u{2FFFF}\u{3FFFE}-\u{3FFFF}" \
              "\u{4FFFE}-\u{4FFFF}\u{5FFFE}-\u{5FFFF}\u{6FFFE}-\u{6FFFF}\u{7FFFE}-\u{7FFFF}\u{8FFFE}-\u{8FFFF}" \
              "\u{9FFFE}-\u{9FFFF}\u{AFFFE}-\u{AFFFF}\u{BFFFE}-\u{BFFFF}\u{CFFFE}-\u{CFFFF}\u{DFFFE}-\u{DFFFF}" \
              "\u{EFFFE}-\u{EFFFF}\u{FFFFE}-\u{FFFFF}\u{10FFFE}-\u{10FFFF}" \
              "]").freeze

            # C.6 inappropriate for plain text (1 ranges)
            C6 = Regexp.new("[" \
              "\u{FFF9}-\u{FFFD}" \
              "]").freeze

            # C.7 inappropriate for canonical representation (1 ranges)
            C7 = Regexp.new("[" \
              "\u{2FF0}-\u{2FFB}" \
              "]").freeze

            # C.8 change display properties or deprecated (4 ranges)
            C8 = Regexp.new("[" \
              "\u{340}-\u{341}\u{200E}-\u{200F}\u{202A}-\u{202E}\u{206A}-\u{206F}" \
              "]").freeze

            # C.9 tagging characters (2 ranges)
            C9 = Regexp.new("[" \
              "\u{E0001}\u{E0020}-\u{E007F}" \
              "]").freeze

            # D.1 characters with bidirectional property R or AL (RandALCat) (34 ranges)
            D1 = Regexp.new("[" \
              "\u{5BE}\u{5C0}\u{5C3}\u{5D0}-\u{5EA}\u{5F0}-\u{5F4}\u{61B}\u{61F}\u{621}-\u{63A}\u{640}-\u{64A}" \
              "\u{66D}-\u{66F}\u{671}-\u{6D5}\u{6DD}\u{6E5}-\u{6E6}\u{6FA}-\u{6FE}\u{700}-\u{70D}\u{710}" \
              "\u{712}-\u{72C}\u{780}-\u{7A5}\u{7B1}\u{200F}\u{FB1D}\u{FB1F}-\u{FB28}\u{FB2A}-\u{FB36}" \
              "\u{FB38}-\u{FB3C}\u{FB3E}\u{FB40}-\u{FB41}\u{FB43}-\u{FB44}\u{FB46}-\u{FBB1}\u{FBD3}-\u{FD3D}" \
              "\u{FD50}-\u{FD8F}\u{FD92}-\u{FDC7}\u{FDF0}-\u{FDFC}\u{FE70}-\u{FE74}\u{FE76}-\u{FEFC}" \
              "]").freeze

            # D.2 characters with bidirectional property L (LCat) (360 ranges)
            D2 = Regexp.new("[" \
              "\u{41}-\u{5A}\u{61}-\u{7A}\u{AA}\u{B5}\u{BA}\u{C0}-\u{D6}\u{D8}-\u{F6}\u{F8}-\u{220}" \
              "\u{222}-\u{233}\u{250}-\u{2AD}\u{2B0}-\u{2B8}\u{2BB}-\u{2C1}\u{2D0}-\u{2D1}\u{2E0}-\u{2E4}" \
              "\u{2EE}\u{37A}\u{386}\u{388}-\u{38A}\u{38C}\u{38E}-\u{3A1}\u{3A3}-\u{3CE}\u{3D0}-\u{3F5}" \
              "\u{400}-\u{482}\u{48A}-\u{4CE}\u{4D0}-\u{4F5}\u{4F8}-\u{4F9}\u{500}-\u{50F}\u{531}-\u{556}" \
              "\u{559}-\u{55F}\u{561}-\u{587}\u{589}\u{903}\u{905}-\u{939}\u{93D}-\u{940}\u{949}-\u{94C}\u{950}" \
              "\u{958}-\u{961}\u{964}-\u{970}\u{982}-\u{983}\u{985}-\u{98C}\u{98F}-\u{990}\u{993}-\u{9A8}" \
              "\u{9AA}-\u{9B0}\u{9B2}\u{9B6}-\u{9B9}\u{9BE}-\u{9C0}\u{9C7}-\u{9C8}\u{9CB}-\u{9CC}\u{9D7}" \
              "\u{9DC}-\u{9DD}\u{9DF}-\u{9E1}\u{9E6}-\u{9F1}\u{9F4}-\u{9FA}\u{A05}-\u{A0A}\u{A0F}-\u{A10}" \
              "\u{A13}-\u{A28}\u{A2A}-\u{A30}\u{A32}-\u{A33}\u{A35}-\u{A36}\u{A38}-\u{A39}\u{A3E}-\u{A40}" \
              "\u{A59}-\u{A5C}\u{A5E}\u{A66}-\u{A6F}\u{A72}-\u{A74}\u{A83}\u{A85}-\u{A8B}\u{A8D}\u{A8F}-\u{A91}" \
              "\u{A93}-\u{AA8}\u{AAA}-\u{AB0}\u{AB2}-\u{AB3}\u{AB5}-\u{AB9}\u{ABD}-\u{AC0}\u{AC9}" \
              "\u{ACB}-\u{ACC}\u{AD0}\u{AE0}\u{AE6}-\u{AEF}\u{B02}-\u{B03}\u{B05}-\u{B0C}\u{B0F}-\u{B10}" \
              "\u{B13}-\u{B28}\u{B2A}-\u{B30}\u{B32}-\u{B33}\u{B36}-\u{B39}\u{B3D}-\u{B3E}\u{B40}" \
              "\u{B47}-\u{B48}\u{B4B}-\u{B4C}\u{B57}\u{B5C}-\u{B5D}\u{B5F}-\u{B61}\u{B66}-\u{B70}\u{B83}" \
              "\u{B85}-\u{B8A}\u{B8E}-\u{B90}\u{B92}-\u{B95}\u{B99}-\u{B9A}\u{B9C}\u{B9E}-\u{B9F}" \
              "\u{BA3}-\u{BA4}\u{BA8}-\u{BAA}\u{BAE}-\u{BB5}\u{BB7}-\u{BB9}\u{BBE}-\u{BBF}\u{BC1}-\u{BC2}" \
              "\u{BC6}-\u{BC8}\u{BCA}-\u{BCC}\u{BD7}\u{BE7}-\u{BF2}\u{C01}-\u{C03}\u{C05}-\u{C0C}" \
              "\u{C0E}-\u{C10}\u{C12}-\u{C28}\u{C2A}-\u{C33}\u{C35}-\u{C39}\u{C41}-\u{C44}\u{C60}-\u{C61}" \
              "\u{C66}-\u{C6F}\u{C82}-\u{C83}\u{C85}-\u{C8C}\u{C8E}-\u{C90}\u{C92}-\u{CA8}\u{CAA}-\u{CB3}" \
              "\u{CB5}-\u{CB9}\u{CBE}\u{CC0}-\u{CC4}\u{CC7}-\u{CC8}\u{CCA}-\u{CCB}\u{CD5}-\u{CD6}\u{CDE}" \
              "\u{CE0}-\u{CE1}\u{CE6}-\u{CEF}\u{D02}-\u{D03}\u{D05}-\u{D0C}\u{D0E}-\u{D10}\u{D12}-\u{D28}" \
              "\u{D2A}-\u{D39}\u{D3E}-\u{D40}\u{D46}-\u{D48}\u{D4A}-\u{D4C}\u{D57}\u{D60}-\u{D61}" \
              "\u{D66}-\u{D6F}\u{D82}-\u{D83}\u{D85}-\u{D96}\u{D9A}-\u{DB1}\u{DB3}-\u{DBB}\u{DBD}" \
              "\u{DC0}-\u{DC6}\u{DCF}-\u{DD1}\u{DD8}-\u{DDF}\u{DF2}-\u{DF4}\u{E01}-\u{E30}\u{E32}-\u{E33}" \
              "\u{E40}-\u{E46}\u{E4F}-\u{E5B}\u{E81}-\u{E82}\u{E84}\u{E87}-\u{E88}\u{E8A}\u{E8D}\u{E94}-\u{E97}" \
              "\u{E99}-\u{E9F}\u{EA1}-\u{EA3}\u{EA5}\u{EA7}\u{EAA}-\u{EAB}\u{EAD}-\u{EB0}\u{EB2}-\u{EB3}\u{EBD}" \
              "\u{EC0}-\u{EC4}\u{EC6}\u{ED0}-\u{ED9}\u{EDC}-\u{EDD}\u{F00}-\u{F17}\u{F1A}-\u{F34}\u{F36}\u{F38}" \
              "\u{F3E}-\u{F47}\u{F49}-\u{F6A}\u{F7F}\u{F85}\u{F88}-\u{F8B}\u{FBE}-\u{FC5}\u{FC7}-\u{FCC}\u{FCF}" \
              "\u{1000}-\u{1021}\u{1023}-\u{1027}\u{1029}-\u{102A}\u{102C}\u{1031}\u{1038}\u{1040}-\u{1057}" \
              "\u{10A0}-\u{10C5}\u{10D0}-\u{10F8}\u{10FB}\u{1100}-\u{1159}\u{115F}-\u{11A2}\u{11A8}-\u{11F9}" \
              "\u{1200}-\u{1206}\u{1208}-\u{1246}\u{1248}\u{124A}-\u{124D}\u{1250}-\u{1256}\u{1258}" \
              "\u{125A}-\u{125D}\u{1260}-\u{1286}\u{1288}\u{128A}-\u{128D}\u{1290}-\u{12AE}\u{12B0}" \
              "\u{12B2}-\u{12B5}\u{12B8}-\u{12BE}\u{12C0}\u{12C2}-\u{12C5}\u{12C8}-\u{12CE}\u{12D0}-\u{12D6}" \
              "\u{12D8}-\u{12EE}\u{12F0}-\u{130E}\u{1310}\u{1312}-\u{1315}\u{1318}-\u{131E}\u{1320}-\u{1346}" \
              "\u{1348}-\u{135A}\u{1361}-\u{137C}\u{13A0}-\u{13F4}\u{1401}-\u{1676}\u{1681}-\u{169A}" \
              "\u{16A0}-\u{16F0}\u{1700}-\u{170C}\u{170E}-\u{1711}\u{1720}-\u{1731}\u{1735}-\u{1736}" \
              "\u{1740}-\u{1751}\u{1760}-\u{176C}\u{176E}-\u{1770}\u{1780}-\u{17B6}\u{17BE}-\u{17C5}" \
              "\u{17C7}-\u{17C8}\u{17D4}-\u{17DA}\u{17DC}\u{17E0}-\u{17E9}\u{1810}-\u{1819}\u{1820}-\u{1877}" \
              "\u{1880}-\u{18A8}\u{1E00}-\u{1E9B}\u{1EA0}-\u{1EF9}\u{1F00}-\u{1F15}\u{1F18}-\u{1F1D}" \
              "\u{1F20}-\u{1F45}\u{1F48}-\u{1F4D}\u{1F50}-\u{1F57}\u{1F59}\u{1F5B}\u{1F5D}\u{1F5F}-\u{1F7D}" \
              "\u{1F80}-\u{1FB4}\u{1FB6}-\u{1FBC}\u{1FBE}\u{1FC2}-\u{1FC4}\u{1FC6}-\u{1FCC}\u{1FD0}-\u{1FD3}" \
              "\u{1FD6}-\u{1FDB}\u{1FE0}-\u{1FEC}\u{1FF2}-\u{1FF4}\u{1FF6}-\u{1FFC}\u{200E}\u{2071}\u{207F}" \
              "\u{2102}\u{2107}\u{210A}-\u{2113}\u{2115}\u{2119}-\u{211D}\u{2124}\u{2126}\u{2128}" \
              "\u{212A}-\u{212D}\u{212F}-\u{2131}\u{2133}-\u{2139}\u{213D}-\u{213F}\u{2145}-\u{2149}" \
              "\u{2160}-\u{2183}\u{2336}-\u{237A}\u{2395}\u{249C}-\u{24E9}\u{3005}-\u{3007}\u{3021}-\u{3029}" \
              "\u{3031}-\u{3035}\u{3038}-\u{303C}\u{3041}-\u{3096}\u{309D}-\u{309F}\u{30A1}-\u{30FA}" \
              "\u{30FC}-\u{30FF}\u{3105}-\u{312C}\u{3131}-\u{318E}\u{3190}-\u{31B7}\u{31F0}-\u{321C}" \
              "\u{3220}-\u{3243}\u{3260}-\u{327B}\u{327F}-\u{32B0}\u{32C0}-\u{32CB}\u{32D0}-\u{32FE}" \
              "\u{3300}-\u{3376}\u{337B}-\u{33DD}\u{33E0}-\u{33FE}\u{3400}-\u{4DB5}\u{4E00}-\u{9FA5}" \
              "\u{A000}-\u{A48C}\u{AC00}-\u{D7A3}\u{E000}-\u{FA2D}\u{FA30}-\u{FA6A}\u{FB00}-\u{FB06}" \
              "\u{FB13}-\u{FB17}\u{FF21}-\u{FF3A}\u{FF41}-\u{FF5A}\u{FF66}-\u{FFBE}\u{FFC2}-\u{FFC7}" \
              "\u{FFCA}-\u{FFCF}\u{FFD2}-\u{FFD7}\u{FFDA}-\u{FFDC}\u{10300}-\u{1031E}\u{10320}-\u{10323}" \
              "\u{10330}-\u{1034A}\u{10400}-\u{10425}\u{10428}-\u{1044D}\u{1D000}-\u{1D0F5}\u{1D100}-\u{1D126}" \
              "\u{1D12A}-\u{1D166}\u{1D16A}-\u{1D172}\u{1D183}-\u{1D184}\u{1D18C}-\u{1D1A9}\u{1D1AE}-\u{1D1DD}" \
              "\u{1D400}-\u{1D454}\u{1D456}-\u{1D49C}\u{1D49E}-\u{1D49F}\u{1D4A2}\u{1D4A5}-\u{1D4A6}" \
              "\u{1D4A9}-\u{1D4AC}\u{1D4AE}-\u{1D4B9}\u{1D4BB}\u{1D4BD}-\u{1D4C0}\u{1D4C2}-\u{1D4C3}" \
              "\u{1D4C5}-\u{1D505}\u{1D507}-\u{1D50A}\u{1D50D}-\u{1D514}\u{1D516}-\u{1D51C}\u{1D51E}-\u{1D539}" \
              "\u{1D53B}-\u{1D53E}\u{1D540}-\u{1D544}\u{1D546}\u{1D54A}-\u{1D550}\u{1D552}-\u{1D6A3}" \
              "\u{1D6A8}-\u{1D7C9}\u{20000}-\u{2A6D6}\u{2F800}-\u{2FA1D}\u{F0000}-\u{FFFFD}" \
              "\u{100000}-\u{10FFFD}" \
              "]").freeze

          end
        end
      end
    end
  end
end
